/*
    This program is free software: you can redistribute it and/or modify
    it under the terms of the GNU General Public License as published by
    the Free Software Foundation, either version 3 of the License, or
    (at your option) any later version.

    This program is distributed in the hope that it will be useful,
    but WITHOUT ANY WARRANTY; without even the implied warranty of
    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
    GNU General Public License for more details.

    You should have received a copy of the GNU General Public License
    along with this program.  If not, see <http://www.gnu.org/licenses/>.
*/

#include <errno.h>
#include <fcntl.h>
#include <glib.h>
#include <glib/gstdio.h>
#include <mysql.h>
#include <string.h>
#include <unistd.h>

#include "common.h"

#include "connection.h"
#include "myloader/myloader_checkpoint.h"
#include "myloader/myloader_global.h"

#define CHECKPOINT_HEADER "# myloader checkpoint "

extern gboolean dry_run;

gboolean checkpoint = FALSE;

static gchar      *checkpoint_path = NULL;
static gchar      *backup_id = NULL;
static int         checkpoint_fd = -1;
static gboolean    resuming = FALSE;
static GMutex      checkpoint_mutex;
static GHashTable *done_objects = NULL;  // "<kind>\t<database>\t<table>" -> TRUE
static GHashTable *done_files = NULL;    // data file -> "<database>\t<table>"
static MYSQL      *checkpoint_conn = NULL;
// The server is queried under its own lock, so a query never delays a record
static GMutex checkpoint_conn_mutex;

gboolean checkpoint_set_file(const gchar *value)
{
  checkpoint = TRUE;
  g_free(checkpoint_path);
  checkpoint_path = NULL;
  // Resolved now: myloader changes to the backup directory before using it
  if (value && *value)
    checkpoint_path = g_path_is_absolute(value) ? g_strdup(value) : g_build_filename(g_get_current_dir(), value, NULL);
  return TRUE;
}

// The same backup restored into other databases must not reuse the checkpoint
void checkpoint_set_backup_id(const gchar *metadata)
{
  if (!checkpoint)
    return;
  gchar  *content = NULL;
  gsize   length = 0;
  GError *error = NULL;
  if (!g_file_get_contents(metadata, &content, &length, &error))
    m_critical("--checkpoint-file needs the backup metadata file: %s", error->message);
  GChecksum *checksum = g_checksum_new(G_CHECKSUM_SHA256);
  g_checksum_update(checksum, (const guchar *)content, length);
  g_checksum_update(checksum, (const guchar *)"\n-B=", 4);
  if (target_db)
    g_checksum_update(checksum, (const guchar *)target_db, strlen(target_db));
  g_checksum_update(checksum, (const guchar *)"\n-s=", 4);
  if (source_db)
    g_checksum_update(checksum, (const guchar *)source_db, strlen(source_db));
  g_free(backup_id);
  backup_id = g_strdup(g_checksum_get_string(checksum));
  g_checksum_free(checksum);
  g_free(content);
}

static gchar *table_key(const gchar *database, const gchar *table)
{
  gchar *escaped_database = g_strescape(database, NULL);
  gchar *escaped_table = g_strescape(table, NULL);
  gchar *key = g_strdup_printf("%s\t%s", escaped_database, escaped_table);
  g_free(escaped_database);
  g_free(escaped_table);
  return key;
}

static gboolean file_of_table(gpointer filename, gpointer table, gpointer key)
{
  (void)filename;
  return !g_strcmp0(table, key);
}

static void forget_table(const gchar *key)
{
  gchar kinds[] = {CHECKPOINT_DATA, CHECKPOINT_INDEXES, CHECKPOINT_CONSTRAINTS};
  guint i;
  for (i = 0; i < G_N_ELEMENTS(kinds); i++)
  {
    gchar *object = g_strdup_printf("%c\t%s", kinds[i], key);
    g_hash_table_remove(done_objects, object);
    g_free(object);
  }
  g_hash_table_foreach_remove(done_files, file_of_table, (gpointer)key);
}

// A record is in the file once fsync() returns, so nothing is lost if myloader dies after it
static void append_record(const gchar *record)
{
  if (checkpoint_fd < 0)
    return;
  gchar  *line = g_strdup_printf("%s\n", record);
  gsize   length = strlen(line), written = 0;
  ssize_t r;
  while (written < length)
  {
    r = write(checkpoint_fd, line + written, length - written);
    if (r < 0 && errno == EINTR)
      continue;
    if (r < 0)
      m_critical("Checkpoint file %s could not be written: %s", checkpoint_path, g_strerror(errno));
    written += r;
  }
  if (fsync(checkpoint_fd))
    m_critical("Checkpoint file %s could not be synced: %s", checkpoint_path, g_strerror(errno));
  g_free(line);
}

static void load_record(gchar *record)
{
  gchar **field = g_strsplit(record, "\t", 4);
  guint   fields = g_strv_length(field);
  gchar  *key = fields >= 3 ? g_strdup_printf("%s\t%s", field[1], field[2]) : NULL;
  switch (fields >= 3 && strlen(field[0]) == 1 ? field[0][0] : 0)
  {
    case CHECKPOINT_CREATING:
    case CHECKPOINT_TABLE:
    case CHECKPOINT_DATA:
    case CHECKPOINT_INDEXES:
    case CHECKPOINT_CONSTRAINTS:
      g_hash_table_add(done_objects, g_strdup(record));
      break;
    case CHECKPOINT_FILE:
      if (fields == 4)
      {
        g_hash_table_insert(done_files, g_strcompress(field[3]), key);
        key = NULL;
        break;
      }
      m_critical("Checkpoint file %s: unexpected record: %s", checkpoint_path, record);
      break;
    case CHECKPOINT_RESET:
      forget_table(key);
      break;
    default:
      m_critical("Checkpoint file %s: unexpected record: %s", checkpoint_path, record);
  }
  g_free(key);
  g_strfreev(field);
}

static void load_checkpoint(void)
{
  gchar  *content = NULL;
  gsize   length = 0;
  GError *error = NULL;
  if (!g_file_get_contents(checkpoint_path, &content, &length, &error))
    m_critical("Checkpoint file %s could not be read: %s", checkpoint_path, error->message);
  gchar *header = g_strdup_printf(CHECKPOINT_HEADER "%s\n", backup_id);
  if (!g_str_has_prefix(content, CHECKPOINT_HEADER))
    m_critical("%s is not a myloader checkpoint file", checkpoint_path);
  if (!g_str_has_prefix(content, header))
    m_critical("Checkpoint file %s belongs to another backup, or to the same backup restored with other -B or -s", checkpoint_path);
  // A record cut by the crash is not complete: it is dropped
  gchar *end = g_strrstr_len(content, length, "\n");
  gsize  complete = end - content + 1;
  if (complete < length && truncate(checkpoint_path, complete))
    m_critical("Checkpoint file %s could not be truncated: %s", checkpoint_path, g_strerror(errno));
  content[complete - 1] = '\0';
  gchar **record = g_strsplit(content + strlen(header), "\n", -1);
  guint   i;
  for (i = 0; record[i] != NULL; i++)
    if (*record[i])
      load_record(record[i]);
  g_strfreev(record);
  g_free(header);
  g_free(content);
}

void checkpoint_initialize(void)
{
  if (!checkpoint || dry_run)
  {
    checkpoint = FALSE;
    return;
  }
  if (checkpoint_path == NULL)
  {
    if (stream)
      m_critical("--checkpoint-file needs a file name with --stream");
    // The current directory is the backup directory
    checkpoint_path = g_build_filename(g_get_current_dir(), CHECKPOINT_DEFAULT_FILENAME, NULL);
  }
  done_objects = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
  done_files = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, g_free);
  if (backup_id == NULL)
    m_critical("--checkpoint-file needs the backup metadata file");
  gboolean exists = g_file_test(checkpoint_path, G_FILE_TEST_EXISTS);
  if (exists && !resume)
    m_critical("Checkpoint file %s found: use --resume to continue the restore, or remove it to start over", checkpoint_path);
  if (!exists && resume)
    m_critical("--resume: checkpoint file %s not found", checkpoint_path);
  if (exists)
  {
    load_checkpoint();
    resuming = TRUE;
    g_message("Resuming the restore from %s: %u data files were restored", checkpoint_path, g_hash_table_size(done_files));
  }
  // To know whether a table was already in the target before it is created
  checkpoint_conn = mysql_init(NULL);
  m_connect(checkpoint_conn);
  execute_gstring(checkpoint_conn, set_session);
  checkpoint_fd = g_open(checkpoint_path, O_WRONLY | O_APPEND | O_CREAT, 0644);
  if (checkpoint_fd < 0)
    m_critical("Checkpoint file %s could not be opened: %s", checkpoint_path, g_strerror(errno));
  if (!exists)
  {
    gchar *header = g_strdup_printf(CHECKPOINT_HEADER "%s", backup_id);
    append_record(header);
    g_free(header);
    g_message("Recording the restore progress in %s", checkpoint_path);
  }
}

gboolean checkpoint_resuming(void)
{
  return resuming;
}

gboolean checkpoint_object_done(gchar kind, const gchar *database, const gchar *table)
{
  if (!resuming)
    return FALSE;
  gchar *key = table_key(database, table);
  gchar *object = g_strdup_printf("%c\t%s", kind, key);
  g_mutex_lock(&checkpoint_mutex);
  gboolean done = g_hash_table_contains(done_objects, object);
  g_mutex_unlock(&checkpoint_mutex);
  g_free(object);
  g_free(key);
  return done;
}

void checkpoint_mark_object_done(gchar kind, const gchar *database, const gchar *table)
{
  if (!checkpoint)
    return;
  gchar *key = table_key(database, table);
  gchar *object = g_strdup_printf("%c\t%s", kind, key);
  g_mutex_lock(&checkpoint_mutex);
  if (!g_hash_table_contains(done_objects, object))
  {
    append_record(object);
    g_hash_table_add(done_objects, object);
    object = NULL;
  }
  g_mutex_unlock(&checkpoint_mutex);
  g_free(object);
  g_free(key);
}

gboolean checkpoint_file_done(const gchar *filename)
{
  if (!resuming)
    return FALSE;
  g_mutex_lock(&checkpoint_mutex);
  gboolean done = g_hash_table_contains(done_files, filename);
  g_mutex_unlock(&checkpoint_mutex);
  return done;
}

// Called after the last COMMIT of the file
void checkpoint_mark_file_done(const gchar *database, const gchar *table, const gchar *filename)
{
  if (!checkpoint)
    return;
  gchar *key = table_key(database, table);
  gchar *escaped_filename = g_strescape(filename, NULL);
  gchar *record = g_strdup_printf("%c\t%s\t%s", CHECKPOINT_FILE, key, escaped_filename);
  g_mutex_lock(&checkpoint_mutex);
  append_record(record);
  g_hash_table_insert(done_files, g_strdup(filename), key);
  g_mutex_unlock(&checkpoint_mutex);
  g_free(record);
  g_free(escaped_filename);
}

// Recorded before the table is dropped: a run that dies after it must not skip its data files
void checkpoint_reset_table(const gchar *database, const gchar *table)
{
  if (!resuming)
    return;
  gchar *key = table_key(database, table);
  gchar *record = g_strdup_printf("%c\t%s", CHECKPOINT_RESET, key);
  g_mutex_lock(&checkpoint_mutex);
  append_record(record);
  forget_table(key);
  g_mutex_unlock(&checkpoint_mutex);
  g_free(record);
  g_free(key);
}

/* INSERT IGNORE skips the rows a data file restored before the crash only in a
 * table with a primary key, or a unique key on NOT NULL columns, that rolled
 * back the rows of the transaction the crash interrupted. A key on an invisible
 * column does not count: when it is the one sql_generate_invisible_primary_key
 * adds on this server, or the dump does not have the invisible columns
 * (--skip-invisible-columns, or an older mydumper), the server gives each row
 * loaded again a new value. */
enum checkpoint_table_state checkpoint_table_state(const gchar *database, const gchar *table)
{
  gchar *escaped_database = g_new(gchar, strlen(database) * 2 + 1);
  gchar *escaped_table = g_new(gchar, strlen(table) * 2 + 1);
  g_mutex_lock(&checkpoint_conn_mutex);
  mysql_ping(checkpoint_conn);
  mysql_real_escape_string(checkpoint_conn, escaped_database, database, strlen(database));
  mysql_real_escape_string(checkpoint_conn, escaped_table, table, strlen(table));
  gchar *query = g_strdup_printf(
      "SELECT UPPER(ENGINE), (SELECT COUNT(*) FROM (SELECT s.INDEX_NAME FROM information_schema.STATISTICS s"
      " JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA = s.TABLE_SCHEMA AND c.TABLE_NAME = s.TABLE_NAME AND c.COLUMN_NAME = s.COLUMN_NAME"
      " WHERE s.TABLE_SCHEMA = '%s' AND s.TABLE_NAME = '%s' AND s.NON_UNIQUE = 0"
      " GROUP BY s.INDEX_NAME HAVING SUM(c.IS_NULLABLE = 'YES' OR c.EXTRA LIKE '%%INVISIBLE%%') = 0) k)"
      " FROM information_schema.TABLES WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s'",
      escaped_database, escaped_table, escaped_database, escaped_table);
  enum checkpoint_table_state state = CHECKPOINT_TABLE_MISSING;
  if (mysql_query(checkpoint_conn, query))
    m_critical("Checkpoint: the engine and keys of %s.%s could not be read: %s", database, table, mysql_error(checkpoint_conn));
  MYSQL_RES *result = mysql_store_result(checkpoint_conn);
  MYSQL_ROW  row = result ? mysql_fetch_row(result) : NULL;
  if (row)
  {
    gboolean transactional = row[0] && (!g_strcmp0(row[0], "INNODB") || !g_strcmp0(row[0], "ROCKSDB") || !g_strcmp0(row[0], "TOKUDB"));
    state = transactional && row[1] && g_ascii_strtoull(row[1], NULL, 10) > 0 ? CHECKPOINT_TABLE_SAFE : CHECKPOINT_TABLE_UNSAFE;
  }
  if (result)
    mysql_free_result(result);
  g_mutex_unlock(&checkpoint_conn_mutex);
  g_free(query);
  g_free(escaped_database);
  g_free(escaped_table);
  return state;
}

/* An ALTER TABLE running when the previous run died is completed by the server
 * without its record. DDL is atomic (MySQL 8.0, MariaDB 10.6), so an error
 * because what it adds already exists means it was completed. Each call has its
 * own connection, so the indexes of several tables are still created at once. */
gboolean checkpoint_resume_ddl(const gchar *database, GString *statements)
{
  gboolean ok = TRUE;
  gchar  **statement = g_strsplit(statements->str, ";\n", -1);
  MYSQL   *conn = mysql_init(NULL);
  m_connect(conn);
  execute_gstring(conn, set_session);
  if (mysql_select_db(conn, database) == 0)
  {
    guint i;
    for (i = 0; statement[i] != NULL && ok; i++)
    {
      if (strlen(statement[i]) <= 2)
        continue;
      if (mysql_query(conn, statement[i]))
      {
        guint en = mysql_errno(conn);
        if (en == 1061 /* ER_DUP_KEYNAME */ || en == 1826 /* ER_FK_DUP_NAME */ || en == 3822 /* ER_CHECK_CONSTRAINT_DUP_NAME */)
          g_message("Checkpoint: %s already done by the previous run: %s", statement[i], mysql_error(conn));
        else
        {
          g_critical("Checkpoint: %s failed: %s", statement[i], mysql_error(conn));
          ok = FALSE;
        }
      }
    }
  }
  else
  {
    g_critical("Checkpoint: could not use database %s: %s", database, mysql_error(conn));
    ok = FALSE;
  }
  mysql_close(conn);
  g_strfreev(statement);
  return ok;
}

/* P is recorded only for a table that is not in the target yet, so --resume
 * never drops a table that was there before the restore. Returns TRUE when a
 * previous run recorded it, as it may then have created it. */
gboolean checkpoint_table_creating(const gchar *database, const gchar *table)
{
  if (!checkpoint)
    return FALSE;
  gboolean created_before = checkpoint_object_done(CHECKPOINT_CREATING, database, table) ||
                            checkpoint_object_done(CHECKPOINT_TABLE, database, table);
  if (created_before || checkpoint_table_state(database, table) == CHECKPOINT_TABLE_MISSING)
    checkpoint_mark_object_done(CHECKPOINT_CREATING, database, table);
  return created_before;
}

void checkpoint_finish(gboolean success)
{
  if (!checkpoint)
    return;
  if (checkpoint_fd >= 0)
    close(checkpoint_fd);
  checkpoint_fd = -1;
  if (checkpoint_conn)
    mysql_close(checkpoint_conn);
  checkpoint_conn = NULL;
  if (success)
  {
    if (g_unlink(checkpoint_path))
      g_warning("Checkpoint file %s could not be removed: %s", checkpoint_path, g_strerror(errno));
  }
  else
    g_message("Restore progress kept in %s: use --resume to continue", checkpoint_path);
  g_hash_table_destroy(done_objects);
  g_hash_table_destroy(done_files);
}
