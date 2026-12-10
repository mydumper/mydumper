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

#include <glib.h>
#include <glib/gstdio.h>
#include <mysql.h>
#include <stdlib.h>
#include <string.h>

#include "common.h"

#include "connection.h"
#include "myloader/myloader.h"
#include "myloader/myloader_checkpoint.h"
#include "myloader/myloader_common.h"
#include "myloader/myloader_global.h"

#define CHECKPOINT_TABLE_NAME "myloader_checkpoint"

extern gboolean dry_run;

gboolean checkpoint = FALSE;
gchar   *checkpoint_database = NULL;

static MYSQL   *checkpoint_conn = NULL;
static GMutex   checkpoint_conn_mutex;
static gchar   *backup_id = NULL;
static gchar   *qualified_table = NULL;
static gboolean resuming = FALSE;
static gboolean completed = FALSE;
// Read only once loaded, so it is read without a lock
static GHashTable *committed_lines = NULL;  // filename -> sorted GArray of struct line_range
static GHashTable *done_objects = NULL;     // "<kind>:<name>" -> TRUE
static GMutex      done_objects_mutex;

struct line_range
{
  guint from;
  guint to;
};

static gint line_range_cmp(gconstpointer a, gconstpointer b)
{
  const struct line_range *ra = a, *rb = b;
  return ra->from < rb->from ? -1 : ra->from > rb->from ? 1
                                                        : 0;
}

static gchar *object_key(gchar kind, const gchar *name)
{
  return g_strdup_printf("%c:%s", kind, name);
}

static gchar *table_name(const gchar *database, const gchar *name)
{
  return database ? g_strdup_printf("%s.%s", database, name) : g_strdup(name);
}

// The same backup restored into other databases must not reuse the checkpoint
static gchar *compute_backup_id(void)
{
  gchar  *content = NULL;
  gsize   length = 0;
  GError *error = NULL;
  if (!g_file_get_contents("metadata", &content, &length, &error))
    m_critical("--checkpoint needs the backup metadata file: %s", error->message);
  GChecksum *checksum = g_checksum_new(G_CHECKSUM_SHA256);
  g_checksum_update(checksum, (const guchar *)content, length);
  g_checksum_update(checksum, (const guchar *)"\n-B=", 4);
  if (target_db)
    g_checksum_update(checksum, (const guchar *)target_db, strlen(target_db));
  g_checksum_update(checksum, (const guchar *)"\n-s=", 4);
  if (source_db)
    g_checksum_update(checksum, (const guchar *)source_db, strlen(source_db));
  gchar *id = g_strdup(g_checksum_get_string(checksum));
  g_checksum_free(checksum);
  g_free(content);
  return id;
}

static void checkpoint_query(const gchar *query)
{
  if (mysql_query(checkpoint_conn, query))
    m_critical("Checkpoint query failed: %s: %s", query, mysql_error(checkpoint_conn));
}

static void add_committed_range(const gchar *filename, guint from, guint to)
{
  GArray *ranges = g_hash_table_lookup(committed_lines, filename);
  if (ranges == NULL)
  {
    ranges = g_array_new(FALSE, FALSE, sizeof(struct line_range));
    g_hash_table_insert(committed_lines, g_strdup(filename), ranges);
  }
  struct line_range range = {from, to};
  g_array_append_val(ranges, range);
}

static void merge_ranges(gpointer key, gpointer value, gpointer user_data)
{
  (void)key;
  (void)user_data;
  GArray *ranges = value;
  g_array_sort(ranges, line_range_cmp);
  guint merged = 0, i;
  for (i = 1; i < ranges->len; i++)
  {
    struct line_range *last = &g_array_index(ranges, struct line_range, merged);
    struct line_range *current = &g_array_index(ranges, struct line_range, i);
    if (current->from <= last->to + 1)
    {
      if (current->to > last->to)
        last->to = current->to;
    }
    else
    {
      merged++;
      g_array_index(ranges, struct line_range, merged) = *current;
    }
  }
  if (ranges->len > 0)
    g_array_set_size(ranges, merged + 1);
}

static void free_ranges(gpointer data)
{
  g_array_free((GArray *)data, TRUE);
}

static void mark_done(gchar kind, const gchar *name);

/* The server still executes what a killed myloader had sent, even a COMMIT
 * that writes a checkpoint after this run read it: waits for the sessions of
 * the previous runs, and kills the idle ones left by a network failure. */
static void wait_previous_sessions(void)
{
  gchar *query = g_strdup_printf(
      "SELECT p.ID, p.COMMAND FROM information_schema.PROCESSLIST p JOIN %s c "
      "ON c.backup_id = '%s' AND c.kind = '%c' AND c.name = CAST(p.ID AS CHAR) "
      "WHERE p.ID <> CONNECTION_ID()",
      qualified_table, backup_id, CHECKPOINT_SESSION);
  guint waited = 0;
  while (TRUE)
  {
    if (mysql_query(checkpoint_conn, query))
      m_critical("Checkpoint: the sessions of the previous run could not be read: %s", mysql_error(checkpoint_conn));
    MYSQL_RES *result = mysql_store_result(checkpoint_conn);
    MYSQL_ROW  row;
    GPtrArray *idle = g_ptr_array_new_with_free_func(g_free);
    guint      running = 0;
    while (result && (row = mysql_fetch_row(result)))
    {
      if (!g_strcmp0(row[1], "Sleep"))
        g_ptr_array_add(idle, g_strdup(row[0]));
      running++;
    }
    if (result)
      mysql_free_result(result);
    guint i;
    for (i = 0; i < idle->len; i++)
    {
      gchar *kill_query = g_strdup_printf("KILL %s", (gchar *)g_ptr_array_index(idle, i));
      g_message("Checkpoint: killing idle session %s of the previous run", (gchar *)g_ptr_array_index(idle, i));
      mysql_query(checkpoint_conn, kill_query);
      g_free(kill_query);
    }
    g_ptr_array_free(idle, TRUE);
    if (running == 0)
      break;
    if (waited % 10 == 0)
      g_message("Checkpoint: waiting for %u sessions of the previous run to end", running);
    g_usleep(G_USEC_PER_SEC / 2);
    waited++;
  }
  g_free(query);
  query = g_strdup_printf("DELETE FROM %s WHERE backup_id = '%s' AND kind = '%c'", qualified_table, backup_id, CHECKPOINT_SESSION);
  checkpoint_query(query);
  g_free(query);
}

static guint load_checkpoint(void)
{
  gchar *query = g_strdup_printf(
      "SELECT kind, name, line_from, line_to FROM %s WHERE backup_id = '%s'",
      qualified_table, backup_id);
  if (mysql_query(checkpoint_conn, query))
    m_critical("Checkpoint could not be read: %s", mysql_error(checkpoint_conn));
  g_free(query);
  MYSQL_RES *result = mysql_use_result(checkpoint_conn);
  MYSQL_ROW  row;
  guint      found = 0, files = 0, objects = 0;
  while ((row = mysql_fetch_row(result)))
  {
    if (row[0][0] == CHECKPOINT_SESSION)
      continue;
    found++;
    if (row[0][0] == CHECKPOINT_STARTED)
      continue;
    if (row[0][0] == CHECKPOINT_COMPLETED)
      completed = TRUE;
    else if (row[0][0] == CHECKPOINT_RANGE)
      add_committed_range(row[1], (guint)strtoul(row[2], NULL, 10), (guint)strtoul(row[3], NULL, 10));
    else
    {
      g_hash_table_insert(done_objects, object_key(row[0][0], row[1]), GINT_TO_POINTER(TRUE));
      if (row[0][0] == CHECKPOINT_FILE)
        files++;
      else
        objects++;
    }
  }
  mysql_free_result(result);
  g_hash_table_foreach(committed_lines, merge_ranges, NULL);
  if (found > 0)
    g_message("Checkpoint: %u data files restored, %u files partially restored, %u schema objects created",
        files, g_hash_table_size(committed_lines), objects);
  return found;
}

void checkpoint_initialize(void)
{
  if (!checkpoint)
    return;
  if (stream)
    m_critical("--checkpoint can not be used with --stream");
  if (mysqldump)
    m_critical("--checkpoint can not be used with --mysqldump");
  if (commit_count <= 1)
    m_critical("--checkpoint needs --queries-per-transaction greater than 1: the checkpoint is committed with the data");
  if (dry_run)
  {
    checkpoint = FALSE;
    return;
  }
  if (checkpoint_database == NULL)
    checkpoint_database = g_strdup("myloader_checkpoint");

  g_mutex_init(&checkpoint_conn_mutex);
  g_mutex_init(&done_objects_mutex);
  committed_lines = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, free_ranges);
  done_objects = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
  backup_id = compute_backup_id();
  qualified_table = g_strdup_printf("`%s`.`%s`", checkpoint_database, CHECKPOINT_TABLE_NAME);

  checkpoint_conn = mysql_init(NULL);
  m_connect(checkpoint_conn);
  // checkpoint_resume_ddl() runs schema statements
  execute_gstring(checkpoint_conn, set_session);
  checkpoint_query("SET SESSION AUTOCOMMIT=1");

  gchar *query = g_strdup_printf("CREATE DATABASE IF NOT EXISTS `%s`", checkpoint_database);
  checkpoint_query(query);
  g_free(query);
  query = g_strdup_printf(
      "CREATE TABLE IF NOT EXISTS %s ("
      "backup_id CHAR(64) NOT NULL, "
      "kind CHAR(1) NOT NULL, "
      "name VARCHAR(512) NOT NULL, "
      "line_from INT UNSIGNED NOT NULL DEFAULT 0, "
      "line_to INT UNSIGNED NOT NULL DEFAULT 0, "
      "created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, "
      "PRIMARY KEY (backup_id, kind, name, line_from)"
      ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
      qualified_table);
  checkpoint_query(query);
  g_free(query);

  wait_previous_sessions();
  guint found = load_checkpoint();
  if (completed)
  {
    // Killed while it was cleaned, the checkpoint keeps more than its marker
    gchar *delete = resume ? g_strdup_printf("DELETE FROM %s WHERE backup_id = '%s' AND kind <> '%c'", qualified_table, backup_id, CHECKPOINT_COMPLETED)
                           : g_strdup_printf("DELETE FROM %s WHERE backup_id = '%s'", qualified_table, backup_id);
    checkpoint_query(delete);
    g_free(delete);
    if (resume)
    {
      g_message("Checkpoint: the restore of this backup was already completed, there is nothing to resume");
      exit(EXIT_SUCCESS);
    }
    g_hash_table_remove_all(committed_lines);
    g_hash_table_remove_all(done_objects);
    found = 0;
  }
  if (found > 0 && !resume)
    m_critical("A checkpoint of this backup was found in %s: use --resume to continue the restore, or delete the rows with backup_id = '%s' to start over",
        qualified_table, backup_id);
  if (found == 0 && resume)
    g_warning("--resume: no checkpoint of this backup was found in %s, restoring everything", qualified_table);
  resuming = resume && found > 0;
  // A run that dies before its first checkpoint may have created tables
  mark_done(CHECKPOINT_STARTED, "");
  if (resuming && drop_database)
  {
    g_warning("--drop-database is ignored when resuming from a checkpoint");
    drop_database = FALSE;
  }
  g_message("Checkpoint enabled on %s, backup_id %s%s", qualified_table, backup_id, resuming ? ", resuming" : "");
}

gboolean checkpoint_resuming(void)
{
  return checkpoint && resuming;
}

static gboolean key_done(gchar kind, const gchar *name)
{
  if (!checkpoint_resuming())
    return FALSE;
  gchar *key = object_key(kind, name);
  g_mutex_lock(&done_objects_mutex);
  gboolean done = g_hash_table_contains(done_objects, key);
  g_mutex_unlock(&done_objects_mutex);
  g_free(key);
  return done;
}

static void mark_done(gchar kind, const gchar *name)
{
  if (!checkpoint)
    return;
  gchar *escaped = g_new(gchar, strlen(name) * 2 + 1);
  g_mutex_lock(&checkpoint_conn_mutex);
  mysql_real_escape_string(checkpoint_conn, escaped, name, strlen(name));
  gchar *query = g_strdup_printf(
      "INSERT IGNORE INTO %s (backup_id, kind, name) VALUES ('%s', '%c', '%s')",
      qualified_table, backup_id, kind, escaped);
  if (mysql_query(checkpoint_conn, query))
  {
    if (mysql_ping(checkpoint_conn) || mysql_query(checkpoint_conn, query))
      m_critical("Checkpoint could not be written: %s", mysql_error(checkpoint_conn));
  }
  g_mutex_unlock(&checkpoint_conn_mutex);
  g_free(query);
  g_free(escaped);
}

gboolean checkpoint_object_done(gchar kind, const gchar *database, const gchar *name)
{
  gchar   *full = table_name(database, name);
  gboolean done = key_done(kind, full);
  g_free(full);
  return done;
}

void checkpoint_mark_object_done(gchar kind, const gchar *database, const gchar *name)
{
  gchar *full = table_name(database, name);
  mark_done(kind, full);
  g_free(full);
}

gboolean checkpoint_file_done(const gchar *filename)
{
  return key_done(CHECKPOINT_FILE, filename);
}

void checkpoint_mark_file_done(const gchar *filename)
{
  mark_done(CHECKPOINT_FILE, filename);
}

gboolean checkpoint_file_has_lines(const gchar *filename)
{
  return checkpoint_resuming() && filename != NULL && g_hash_table_contains(committed_lines, filename);
}

gboolean checkpoint_line_committed(const gchar *filename, guint line)
{
  GArray *ranges = g_hash_table_lookup(committed_lines, filename);
  if (ranges == NULL || ranges->len == 0)
    return FALSE;
  guint low = 0, high = ranges->len;
  while (low < high)
  {
    guint mid = low + (high - low) / 2;
    if (g_array_index(ranges, struct line_range, mid).from <= line)
      low = mid + 1;
    else
      high = mid;
  }
  if (low == 0)
    return FALSE;
  return line <= g_array_index(ranges, struct line_range, low - 1).to;
}

void checkpoint_append_lines(MYSQL *conn, GString *pending, const gchar *filename, guint line_from, guint line_to)
{
  gsize  length = strlen(filename);
  gchar *escaped = g_new(gchar, length * 2 + 1);
  mysql_real_escape_string(conn, escaped, filename, length);
  g_string_append_printf(pending, "%s('%s','%c','%s',%u,%u)",
      pending->len ? "," : "", backup_id, CHECKPOINT_RANGE, escaped, line_from, line_to);
  g_free(escaped);
}

GString *checkpoint_build_insert(GString *pending)
{
  GString *insert = g_string_sized_new(pending->len + 128);
  g_string_append_printf(insert, "INSERT INTO %s (backup_id, kind, name, line_from, line_to) VALUES ", qualified_table);
  g_string_append_len(insert, pending->str, pending->len);
  // A table restored again records its lines again
  g_string_append(insert, " ON DUPLICATE KEY UPDATE line_to = VALUES(line_to)");
  return insert;
}

/* An ALTER TABLE running when the previous run died is completed by the server
 * without its checkpoint. DDL is atomic (MySQL 8.0, MariaDB 10.6), so an error
 * because what it adds already exists means it was completed. */
gboolean checkpoint_resume_ddl(const gchar *database, GString *statements)
{
  gboolean ok = TRUE;
  gchar  **statement = g_strsplit(statements->str, ";\n", -1);
  g_mutex_lock(&checkpoint_conn_mutex);
  if (mysql_ping(checkpoint_conn) == 0 && mysql_select_db(checkpoint_conn, database) == 0)
  {
    guint i;
    for (i = 0; statement[i] != NULL && ok; i++)
    {
      if (strlen(statement[i]) <= 2)
        continue;
      if (mysql_query(checkpoint_conn, statement[i]))
      {
        guint en = mysql_errno(checkpoint_conn);
        if (en == 1061 /* ER_DUP_KEYNAME */ || en == 1826 /* ER_FK_DUP_NAME */ || en == 3822 /* ER_CHECK_CONSTRAINT_DUP_NAME */)
          g_message("Checkpoint: %s already done by the previous run: %s", statement[i], mysql_error(checkpoint_conn));
        else
        {
          g_critical("Checkpoint: %s failed: %s", statement[i], mysql_error(checkpoint_conn));
          ok = FALSE;
        }
      }
    }
  }
  else
  {
    g_critical("Checkpoint: could not use database %s: %s", database, mysql_error(checkpoint_conn));
    ok = FALSE;
  }
  g_mutex_unlock(&checkpoint_conn_mutex);
  g_strfreev(statement);
  return ok;
}

// A non transactional table keeps rows whose checkpoint was not committed
enum checkpoint_table_state checkpoint_table_state(const gchar *database, const gchar *table)
{
  gchar *escaped_database = g_new(gchar, strlen(database) * 2 + 1);
  gchar *escaped_table = g_new(gchar, strlen(table) * 2 + 1);
  g_mutex_lock(&checkpoint_conn_mutex);
  mysql_ping(checkpoint_conn);
  mysql_real_escape_string(checkpoint_conn, escaped_database, database, strlen(database));
  mysql_real_escape_string(checkpoint_conn, escaped_table, table, strlen(table));
  gchar *query = g_strdup_printf(
      "SELECT UPPER(ENGINE) FROM information_schema.TABLES WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s'",
      escaped_database, escaped_table);
  enum checkpoint_table_state state = CHECKPOINT_TABLE_MISSING;
  if (mysql_query(checkpoint_conn, query))
    m_critical("Checkpoint: the engine of %s.%s could not be read: %s", database, table, mysql_error(checkpoint_conn));
  MYSQL_RES *result = mysql_store_result(checkpoint_conn);
  MYSQL_ROW  row = result ? mysql_fetch_row(result) : NULL;
  if (row)
  {
    // A view has no engine
    state = row[0] == NULL || !g_strcmp0(row[0], "INNODB") || !g_strcmp0(row[0], "ROCKSDB") || !g_strcmp0(row[0], "TOKUDB")
                ? CHECKPOINT_TABLE_TRANSACTIONAL
                : CHECKPOINT_TABLE_NOT_TRANSACTIONAL;
  }
  if (result)
    mysql_free_result(result);
  g_mutex_unlock(&checkpoint_conn_mutex);
  g_free(query);
  g_free(escaped_database);
  g_free(escaped_table);
  return state;
}

// Before dropping it, so that the next run does not skip it if this one dies in between
void checkpoint_unmark_object(gchar kind, const gchar *database, const gchar *name)
{
  if (!checkpoint)
    return;
  gchar *full = table_name(database, name);
  gchar *key = object_key(kind, full);
  g_mutex_lock(&done_objects_mutex);
  g_hash_table_remove(done_objects, key);
  g_mutex_unlock(&done_objects_mutex);
  g_free(key);
  gchar *escaped = g_new(gchar, strlen(full) * 2 + 1);
  g_mutex_lock(&checkpoint_conn_mutex);
  mysql_real_escape_string(checkpoint_conn, escaped, full, strlen(full));
  gchar *query = g_strdup_printf("DELETE FROM %s WHERE backup_id = '%s' AND kind = '%c' AND name = '%s'",
      qualified_table, backup_id, kind, escaped);
  if (mysql_query(checkpoint_conn, query) && (mysql_ping(checkpoint_conn) || mysql_query(checkpoint_conn, query)))
    m_critical("Checkpoint could not be written: %s", mysql_error(checkpoint_conn));
  g_mutex_unlock(&checkpoint_conn_mutex);
  g_free(query);
  g_free(escaped);
  g_free(full);
}

void checkpoint_register_connection(gulong connection_id)
{
  if (!checkpoint)
    return;
  gchar *name = g_strdup_printf("%lu", connection_id);
  mark_done(CHECKPOINT_SESSION, name);
  g_free(name);
}

void checkpoint_finish(gboolean success)
{
  if (!checkpoint)
    return;
  if (success)
  {
    // Written first: a --resume after the restore completed has nothing to do
    mark_done(CHECKPOINT_COMPLETED, "");
    gchar *query = g_strdup_printf(
        "DELETE FROM %s WHERE backup_id = '%s' AND kind <> '%c'",
        qualified_table, backup_id, CHECKPOINT_COMPLETED);
    g_mutex_lock(&checkpoint_conn_mutex);
    if (mysql_query(checkpoint_conn, query) && (mysql_ping(checkpoint_conn) || mysql_query(checkpoint_conn, query)))
      g_warning("Checkpoint could not be cleaned: %s", mysql_error(checkpoint_conn));
    else
      g_message("Restore completed: checkpoint of %s marked as completed", qualified_table);
    g_mutex_unlock(&checkpoint_conn_mutex);
    g_free(query);
  }
  else
    g_message("Restore finished with errors: checkpoint kept in %s, use --resume to continue", qualified_table);
  mysql_close(checkpoint_conn);
  checkpoint_conn = NULL;
}
