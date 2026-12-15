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

        Authors:    David Ducos, Percona (david dot ducos at percona dot com)
*/

#include <glib/gstdio.h>
#include <mysql.h>
#include <string.h>

#include "myloader/myloader.h"
#include "myloader/myloader_common.h"
#include "myloader/myloader_control_job.h"
#include "myloader/myloader_global.h"
#include "myloader/myloader_process_filename.h"

GThread *stream_thread = NULL;
void    *process_stream(struct configuration *stream_conf);

static GMutex  *metadata_header_mutex = NULL;
static gboolean metadata_header_done = FALSE;
static GCond   *metadata_header_cond = NULL;

void initialize_stream(struct configuration *c)
{
  stream_thread = m_thread_new("myloader_stream", (GThreadFunc)process_stream, c, "Stream thread could not be created");
  metadata_header_mutex = g_mutex_new();
  metadata_header_cond = g_cond_new();
}

void wait_stream_to_finish()
{
  g_thread_join(stream_thread);
}

void wait_stream_to_process_metadata_header()
{
  g_mutex_lock(metadata_header_mutex);
  while (!metadata_header_done)
    g_cond_wait(metadata_header_cond, metadata_header_mutex);
  g_mutex_unlock(metadata_header_mutex);
}

void metadata_has_been_processed()
{
  g_mutex_lock(metadata_header_mutex);
  metadata_header_done = TRUE;
  g_cond_signal(metadata_header_cond);
  g_mutex_unlock(metadata_header_mutex);
}

size_t read_stream_line(char *buffer, int c_to_read)
{
  size_t bytes = fread(buffer, sizeof(char), c_to_read, stdin);
  return bytes;
}

void flush(char *buffer, int from, int to, FILE *file, guint *total_size)
{
  /*  if (to>from){
      char * tmp=g_strndup(&(buffer[from]),to-from);
      g_message("Flushing data %d: %s",to-from, tmp);
      g_free(tmp);
    }
    */
  if (file)
  {
    if (write_file(file, &(buffer[from]), to - from + 1) != to - from + 1)
      g_critical("Error on writing");
    *total_size = *total_size + (to - from) + 1;
  }
}

gboolean has_mydumper_suffix(gchar *line)
{
  return m_filename_has_suffix(line, ".dat") ||
         m_filename_has_suffix(line, ".sql") ||
         g_strstr_len(line, -1, "metadata.partial") ||
         g_str_has_prefix(line, "metadata");
}

/*
  mysqldump stream (--mysqldump --stream)

  A dump made by mysqldump with its default options is split, by the comment
  titles that mysqldump writes before each section, into the files that
  mydumper would have written, so they are restored in parallel:

    -- Current Database: `db`                   db-schema-create.sql
    -- Table structure for table `t`            db.t-schema.sql
    -- Dumping data for table `t`               db.t.NNNNN.sql and the triggers
                                                in db.t-schema-triggers.sql
    -- Temporary view structure for view `v`    db.v-schema.sql, a placeholder table
    -- Final view structure for view `v`        db.v-schema-view.sql
    -- Dumping routines for database 'db'       db-schema-routines.sql
    -- Dumping events for database 'db'         db-schema-events.sql

  The session settings in the header of the dump (character set, time zone,
  sql_mode, foreign and unique checks) are written at the top of every file.
  What only makes sense when the whole dump runs in a single session is left
  out: saving the settings in @OLD_ variables and restoring them at the end,
  SQL_LOG_BIN (myloader decides it with --enable-binlog), GTID_PURGED,
  LOCK TABLES / UNLOCK TABLES around the data, and DROP TABLE IF EXISTS
  before CREATE TABLE (myloader decides it with --drop-table).
*/

#define MYSQLDUMP_DATA_FILE_SIZE (64 * 1024 * 1024)

enum mysqldump_section
{
  MYSQLDUMP_HEADER,
  MYSQLDUMP_DATABASE,
  MYSQLDUMP_TABLE,
  MYSQLDUMP_DATA,
  MYSQLDUMP_TEMPORARY_VIEW,
  MYSQLDUMP_VIEW,
  MYSQLDUMP_ROUTINES,
  MYSQLDUMP_EVENTS,
  MYSQLDUMP_SKIP
};

struct mysqldump_title
{
  const gchar           *prefix;
  enum mysqldump_section section;
};

static const struct mysqldump_title mysqldump_titles[] = {
    {"-- Current Database: ", MYSQLDUMP_DATABASE},
    {"-- Table structure for table ", MYSQLDUMP_TABLE},
    {"-- Dumping data for table ", MYSQLDUMP_DATA},
    {"-- Temporary view structure for view ", MYSQLDUMP_TEMPORARY_VIEW},
    {"-- Temporary table structure for view ", MYSQLDUMP_TEMPORARY_VIEW},
    {"-- Final view structure for view ", MYSQLDUMP_VIEW},
    {"-- Dumping routines for database ", MYSQLDUMP_ROUTINES},
    {"-- Dumping events for database ", MYSQLDUMP_EVENTS},
    {"-- GTID state at the beginning of the backup", MYSQLDUMP_SKIP},
    {"-- Position to start replication or point-in-time recovery from", MYSQLDUMP_SKIP},
    {NULL, MYSQLDUMP_SKIP}};

struct mysqldump_stream
{
  GString               *header;
  GRegex                *old_variable_regex;
  enum mysqldump_section section;
  gchar                 *database;  // name of the current database in the filenames
  GHashTable            *databases_created;
  GHashTable            *filename_names;  // real name -> name in the filenames
  guint                  masquerade_number;
  gchar                 *object;  // quoted name of the table or view of the section
  gchar                 *object_in_filename;
  FILE                  *file;
  gchar                 *filename;
  guint64                file_size;
  guint                  part;
  gboolean               in_create_table;
  gboolean               in_triggers;
  GString               *statement;  // CREATE DATABASE or the columns of a temporary view
};

// @return the identifier quoted with ` that starts at the first ` or ' of
// title, as it is written in SQL
static gchar *mysqldump_quoted_name(const gchar *title)
{
  const gchar *from = strpbrk(title, "`'");
  if (!from)
    return NULL;
  gchar        quote = *from;
  const gchar *to = strrchr(title, quote);
  if (to <= from)
    return NULL;
  gchar *name = g_strndup(from + 1, to - from - 1);
  if (quote == '\'')
  {
    // routines and events titles: 'db', the name is not escaped
    gchar **sp = g_strsplit(name, "`", -1);
    g_free(name);
    name = g_strjoinv("``", sp);
    g_strfreev(sp);
  }
  gchar *r = g_strdup_printf("`%s`", name);
  g_free(name);
  return r;
}

static gchar *mysqldump_unquote(const gchar *quoted)
{
  gchar  *inner = g_strndup(quoted + 1, strlen(quoted) - 2);
  gchar **sp = g_strsplit(inner, "``", -1);
  gchar  *r = g_strjoinv("`", sp);
  g_strfreev(sp);
  g_free(inner);
  return r;
}

// Names that cannot be used in a filename are replaced, as mydumper does, by
// mydumper_N: myloader reads the real name from the CREATE statement
static gchar *mysqldump_name_in_filename(struct mysqldump_stream *ms, const gchar *real_name)
{
  gchar *name = g_hash_table_lookup(ms->filename_names, real_name);
  if (name)
    return name;
  if (!*real_name || strpbrk(real_name, "./\\`\n\r") || g_str_has_prefix(real_name, "mydumper_"))
    name = g_strdup_printf("mydumper_mysqldump_%u", ms->masquerade_number++);
  else
    name = g_strdup(real_name);
  g_hash_table_insert(ms->filename_names, g_strdup(real_name), name);
  return name;
}

static void mysqldump_write(struct mysqldump_stream *ms, const gchar *str, gsize len)
{
  if (fwrite(str, 1, len, ms->file) != len)
    m_critical("Error writing %s: %s", ms->filename, g_strerror(errno));
  ms->file_size += len;
}

static void mysqldump_open_file(struct mysqldump_stream *ms, gchar *filename)
{
  ms->filename = filename;
  gchar *path = g_build_filename(directory, filename, NULL);
  ms->file = g_fopen(path, "w");
  if (!ms->file)
    m_critical("Cannot create %s: %s", path, g_strerror(errno));
  g_free(path);
  ms->file_size = 0;
  mysqldump_write(ms, ms->header->str, ms->header->len);
}

static void mysqldump_close_file(struct mysqldump_stream *ms)
{
  if (!ms->file)
    return;
  fclose(ms->file);
  ms->file = NULL;
  trace("mysqldump stream: %s completed", ms->filename);
  process_filename_push(ms->filename);
  g_free(ms->filename);
  ms->filename = NULL;
}

static void mysqldump_require_database(struct mysqldump_stream *ms)
{
  if (ms->database)
    return;
  if (target_db && !strchr(target_db, ':'))
  {
    ms->database = g_strdup(mysqldump_name_in_filename(ms, target_db));
    return;
  }
  m_critical("The mysqldump stream does not say which database it holds (it was not taken with --databases or --all-databases): use -B to name the database where it must be restored");
}

// Opens the file of the table or view of the section with suffix, if it was not opened yet
static void mysqldump_object_file(struct mysqldump_stream *ms, const gchar *suffix)
{
  if (ms->file)
    return;
  mysqldump_require_database(ms);
  mysqldump_open_file(ms, g_strdup_printf("%s.%s%s.sql", ms->database, ms->object_in_filename, suffix));
}

static void mysqldump_database_file(struct mysqldump_stream *ms, const gchar *suffix)
{
  if (ms->file)
    return;
  mysqldump_require_database(ms);
  mysqldump_open_file(ms, g_strdup_printf("%s-%s.sql", ms->database, suffix));
}

static void mysqldump_end_section(struct mysqldump_stream *ms)
{
  switch (ms->section)
  {
    case MYSQLDUMP_DATABASE:
      if (ms->database && !g_hash_table_contains(ms->databases_created, ms->database))
      {
        g_hash_table_add(ms->databases_created, g_strdup(ms->database));
        mysqldump_database_file(ms, "schema-create");
        if (ms->statement->len)
          mysqldump_write(ms, ms->statement->str, ms->statement->len);
        else
        {
          // taken with --no-create-db
          gchar *create = g_strdup_printf("CREATE DATABASE IF NOT EXISTS %s;\n", ms->object);
          mysqldump_write(ms, create, strlen(create));
          g_free(create);
        }
      }
      break;
    case MYSQLDUMP_TEMPORARY_VIEW:
      // The dependency placeholder of the view, as mydumper writes it, which
      // lets views that use other views be created in any order
      if (ms->statement->len)
      {
        mysqldump_object_file(ms, "-schema");
        gchar *create = g_strdup_printf("CREATE TABLE IF NOT EXISTS %s(\n%s\n) ENGINE=MEMORY;\n", ms->object, ms->statement->str);
        mysqldump_write(ms, create, strlen(create));
        g_free(create);
      }
      break;
    default:
      break;
  }
  mysqldump_close_file(ms);
  g_string_set_size(ms->statement, 0);
  g_free(ms->object);
  ms->object = NULL;
  ms->object_in_filename = NULL;
  ms->in_create_table = FALSE;
  ms->in_triggers = FALSE;
  ms->part = 0;
}

static void mysqldump_start_section(struct mysqldump_stream *ms, enum mysqldump_section section, const gchar *title)
{
  mysqldump_end_section(ms);
  ms->section = section;
  if (section == MYSQLDUMP_SKIP)
    return;
  ms->object = mysqldump_quoted_name(title);
  if (!ms->object)
  {
    gchar *t = g_strchomp(g_strdup(title));
    g_warning("mysqldump stream: no name found in `%s`, skipping the section", t);
    g_free(t);
    ms->section = MYSQLDUMP_SKIP;
    return;
  }
  gchar *real_name = mysqldump_unquote(ms->object);
  ms->object_in_filename = mysqldump_name_in_filename(ms, real_name);
  g_free(real_name);
  switch (section)
  {
    case MYSQLDUMP_DATABASE:
      g_free(ms->database);
      ms->database = g_strdup(ms->object_in_filename);
      break;
    case MYSQLDUMP_ROUTINES:
    case MYSQLDUMP_EVENTS:
      // the database of the routines is the one of the title
      g_free(ms->database);
      ms->database = g_strdup(ms->object_in_filename);
      break;
    default:
      break;
  }
}

static enum mysqldump_section mysqldump_title_section(const gchar *line, gboolean *found)
{
  guint i;
  for (i = 0; mysqldump_titles[i].prefix; i++)
  {
    if (g_str_has_prefix(line, mysqldump_titles[i].prefix))
    {
      *found = TRUE;
      return mysqldump_titles[i].section;
    }
  }
  *found = FALSE;
  return MYSQLDUMP_SKIP;
}

// The header of the dump saves the session settings in @OLD_ variables and
// changes them: only the change is kept, as /*!40101 SET ... */; which is
// what myloader expects at the top of the files
static void mysqldump_header_line(struct mysqldump_stream *ms, const gchar *line)
{
  if (!g_str_has_prefix(line, "/*!"))
    // SET @@SESSION.SQL_LOG_BIN, SET @MYSQLDUMP_TEMP_LOG_BIN, MariaDB /*M!...
    return;
  gchar *set = g_regex_replace_literal(ms->old_variable_regex, line, -1, 0, "", 0, NULL);
  if (!set)
    return;
  const gchar *version_end = set + 3;
  while (g_ascii_isdigit(*version_end))
    version_end++;
  if (g_str_has_prefix(version_end, " SET ") && !strchr(version_end, '@') &&
      !g_regex_match_simple("^ SET\\s*,?\\s*\\*/", version_end, 0, 0))
  {
    // myloader expects /*!40: the header of MySQL 8.0 has /*!50503 SET NAMES
    if (set[3] == '4')
      g_string_append(ms->header, set);
    else
    {
      g_string_append(ms->header, "/*!40101");
      g_string_append(ms->header, version_end);
    }
  }
  g_free(set);
}

// The end of the dump restores the settings saved in the header
static gboolean mysqldump_is_restore_of_saved_settings(const gchar *line)
{
  if (!g_str_has_prefix(line, "/*") && !g_str_has_prefix(line, "SET "))
    return FALSE;
  return strstr(line, "=@OLD_") || strstr(line, "@MYSQLDUMP_TEMP_LOG_BIN") || g_str_has_prefix(line, "/*!50112 ");
}

static gboolean mysqldump_is_lock_or_keys_statement(const gchar *line)
{
  return g_str_has_prefix(line, "LOCK TABLES ") || g_str_has_prefix(line, "UNLOCK TABLES;") ||
         (g_str_has_prefix(line, "/*!40000 ALTER TABLE ") && (strstr(line, " DISABLE KEYS */;") || strstr(line, " ENABLE KEYS */;"))) ||
         !g_ascii_strncasecmp(line, "set autocommit=0;", 17) || !g_ascii_strncasecmp(line, "commit;", 7);
}

// Adds the column whose quoted name starts at from to the placeholder table of the view
static gboolean mysqldump_add_view_column(struct mysqldump_stream *ms, const gchar *from)
{
  const gchar *to = from + 1;
  while (*to && !(*to == '`' && to[1] != '`'))
    to += (*to == '`') ? 2 : 1;
  if (*to != '`')
    return FALSE;
  g_string_append_printf(ms->statement, "%s%.*s int", ms->statement->len ? ",\n" : "", (int)(to - from + 1), from);
  return TRUE;
}

static void mysqldump_section_line(struct mysqldump_stream *ms, const gchar *line, gsize len)
{
  if (mysqldump_is_restore_of_saved_settings(line))
    return;
  gboolean blank = line[0] == '\n';
  switch (ms->section)
  {
    case MYSQLDUMP_HEADER:
      mysqldump_header_line(ms, line);
      break;
    case MYSQLDUMP_DATABASE:
      if (g_str_has_prefix(line, "CREATE DATABASE "))
        g_string_append_len(ms->statement, line, len);
      break;
    case MYSQLDUMP_TABLE:
      // Only CREATE TABLE: not DROP TABLE IF EXISTS nor the character_set_client switch around it
      if (g_str_has_prefix(line, "CREATE TABLE "))
        ms->in_create_table = TRUE;
      if (ms->in_create_table)
      {
        mysqldump_object_file(ms, "-schema");
        mysqldump_write(ms, line, len);
        if (g_str_has_suffix(line, ";\n"))
          ms->in_create_table = FALSE;
      }
      break;
    case MYSQLDUMP_DATA:
      if (!ms->in_triggers)
      {
        if (g_str_has_prefix(line, "INSERT ") || g_str_has_prefix(line, "REPLACE "))
        {
          if (ms->file && ms->file_size >= MYSQLDUMP_DATA_FILE_SIZE)
          {
            mysqldump_close_file(ms);
            ms->part++;
          }
          if (!ms->file)
          {
            gchar *suffix = g_strdup_printf(".%05u", ms->part);
            mysqldump_object_file(ms, suffix);
            g_free(suffix);
          }
          mysqldump_write(ms, line, len);
          break;
        }
        if (blank || mysqldump_is_lock_or_keys_statement(line) || g_str_has_prefix(line, "-- "))
          break;
        // The triggers of the table follow its data
        mysqldump_close_file(ms);
        ms->in_triggers = TRUE;
      }
      mysqldump_object_file(ms, "-schema-triggers");
      mysqldump_write(ms, line, len);
      break;
    case MYSQLDUMP_TEMPORARY_VIEW:
    {
      // The columns of the view: ` 1 AS `col`,` or, from older versions, `  `col` tinyint NOT NULL,`
      const gchar *p = line;
      while (*p == ' ')
        p++;
      if (*p == '`' && p != line)
      {
        mysqldump_add_view_column(ms, p);
        break;
      }
      for (p = strstr(line, " AS `"); p; p = strstr(p + 1, " AS `"))
        if (!mysqldump_add_view_column(ms, p + 4))
          break;
      break;
    }
    case MYSQLDUMP_VIEW:
      if (blank)
        break;
      if (!ms->file)
      {
        mysqldump_object_file(ms, "-schema-view");
        // The placeholder table of the view
        gchar *drop = g_strdup_printf("DROP TABLE IF EXISTS %s;\n", ms->object);
        mysqldump_write(ms, drop, strlen(drop));
        g_free(drop);
      }
      mysqldump_write(ms, line, len);
      break;
    case MYSQLDUMP_ROUTINES:
      mysqldump_database_file(ms, "schema-routines");
      mysqldump_write(ms, line, len);
      break;
    case MYSQLDUMP_EVENTS:
      mysqldump_database_file(ms, "schema-events");
      mysqldump_write(ms, line, len);
      break;
    case MYSQLDUMP_SKIP:
      break;
  }
}

static void process_mysqldump_stream()
{
  struct mysqldump_stream ms;
  memset(&ms, 0, sizeof(ms));
  ms.header = g_string_sized_new(512);
  ms.statement = g_string_sized_new(512);
  ms.section = MYSQLDUMP_HEADER;
  ms.old_variable_regex = g_regex_new("@OLD_\\w+\\s*=\\s*@@\\w+\\s*,?\\s*", G_REGEX_CASELESS, 0, NULL);
  ms.databases_created = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
  ms.filename_names = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, g_free);

  // There is no metadata in a mysqldump stream
  gchar *metadata_path = g_build_filename(directory, "metadata.header", NULL);
  if (!g_file_set_contents(metadata_path, "# mysqldump stream\n[config]\nquote-character = BACKTICK\n", -1, NULL))
    m_critical("Cannot create %s", metadata_path);
  g_free(metadata_path);
  process_filename_push("metadata.header");

  gchar   *line = NULL;
  size_t   capacity = 0;
  ssize_t  len;
  gboolean previous_was_dashes = FALSE, sections_found = FALSE;
  GString *fixed_line = g_string_sized_new(128);
  while ((len = getline(&line, &capacity, stdin)) != -1)
  {
    gchar *l = line;
    if (line[len - 1] != '\n')
    {
      g_string_assign(fixed_line, line);
      g_string_append_c(fixed_line, '\n');
      l = fixed_line->str;
      len++;
    }
    if (!strcmp(l, "--\n"))
    {
      // The line before and after the title of a section, a comment that is not restored
      previous_was_dashes = TRUE;
      continue;
    }
    if (g_str_has_prefix(l, "-- Dump completed"))
    {
      mysqldump_end_section(&ms);
      ms.section = MYSQLDUMP_SKIP;
      previous_was_dashes = FALSE;
      continue;
    }
    if (previous_was_dashes)
    {
      previous_was_dashes = FALSE;
      gboolean               found = FALSE;
      enum mysqldump_section section = mysqldump_title_section(l, &found);
      if (found)
      {
        sections_found = TRUE;
        mysqldump_start_section(&ms, section, l);
        continue;
      }
    }
    mysqldump_section_line(&ms, l, len);
  }
  if (ferror(stdin))
    m_critical("Error reading the mysqldump stream: %s", g_strerror(errno));
  mysqldump_end_section(&ms);
  if (!sections_found)
    m_critical("No mysqldump section was found in the stream: the dump must be taken with comments, without --skip-comments or --compact");
  g_free(line);
  g_string_free(fixed_line, TRUE);
  g_string_free(ms.header, TRUE);
  g_string_free(ms.statement, TRUE);
  g_regex_unref(ms.old_variable_regex);
  g_hash_table_destroy(ms.databases_created);
  g_hash_table_destroy(ms.filename_names);
  g_free(ms.database);
}

void *process_stream(struct configuration *stream_conf)
{
  (void)stream_conf;
  set_thread_name("STT");
  if (mysqldump)
  {
    process_mysqldump_stream();
    process_filename_queue_end();
    return NULL;
  }
  char *filename = NULL, *real_filename = NULL, *previous_filename = NULL;
  guint stream_buffer_size = no_stream ? STREAM_BUFFER_SIZE_NO_STREAM : STREAM_BUFFER_SIZE;
  char *buffer = g_new(char, stream_buffer_size);
  FILE *file = NULL;
  guint pos = 0, buffer_len = 0;
  guint diff = 0, i = 0, line_from = 0, line_end = 0;
  guint initial_pos = 0;
  guint total_size = 0;
  guint file_size_from_stream = 0;
  for (i = 0; i < stream_buffer_size; i++)
  {
    buffer[i] = '\0';
  }
  while (TRUE)
  {
    // Reads from stdin and fills the buffer from last position
  read_more:
    buffer_len = fread(&(buffer[diff]), sizeof(char), stream_buffer_size - 1 - diff, stdin) + diff;

    if (buffer_len == diff)
    {
      // This menas that there is nothing else to read from stdin
      // so, we need to flush and EXIT.
      flush(buffer, 0, buffer_len - 1, file, &total_size);
      break;
    }

    if (!buffer_len)
      // We read nothing, we have to EXIT
      break;

    {
      // mydumper stream

      // We have data to process
      // we always start reading from the begining of the buffer
      pos = 0;
      diff = 0;
      while (pos < buffer_len)
      {
        initial_pos = pos;
        while (buffer[pos] == '\n')
          // local new lines are ignored at this point, it will be written
          pos++;

        // we need to determine the right line_from
        if (initial_pos != pos)
        {
          line_from = pos - 1;
        }
        else
        {
          line_from = pos;
        }

        // We process by line to correctly detect the header
        while (pos < buffer_len && buffer[pos] != '\n')
        {
          pos++;
        }

        line_end = pos;

        // At this point we know:
        // - line_from
        // - line_end

        // is it a line?
        if (buffer[line_end] == '\n')
        {
          // As it is a line we need to detect if it is a header
          if (g_str_has_prefix(&(buffer[line_from]), "\n-- "))
          {
            // header tag detected
            if (file != NULL)
            {
              // Another file was being written, we might need to flush from initial_pos to line_from
              if (initial_pos < line_from)
              {
                // flushing from initial_pos to line_from - 1
                flush(buffer, initial_pos, line_from - 1, file, &total_size);
              }
              if (!no_stream)
              {
                // Content of the file are comming from stdin, it is not sharing the backup dir
                if (total_size < file_size_from_stream)
                {
                  // The file size reported in the header is not the same that the amount of data written
                  // this means that the content of the file has the header tag
                  // we need to flush and continue
                  flush(buffer, line_from, line_end - 1, file, &total_size);
                  trace("Different file size in %s. Should be: %d | Written: %d. But continuing", filename, file_size_from_stream, total_size);
                  continue;
                }
                else if (total_size > file_size_from_stream)
                {
                  // we wrote on the file more data than the file size reported in the header
                  m_critical("Different file size in %s. Should be: %d | Written: %d", filename, file_size_from_stream, total_size);
                }
                else
                {
                  // The amount of data written and the file size reported in the header match!
                  total_size = 0;
                }
              }
              else
              {
                // we do not expect file size reported on the header in this case
                if (total_size > 0)
                  m_critical("Different file size in %s. Should be: 0 | Written: %d", filename, total_size);
              }
              previous_filename = g_strdup(filename);
              g_free(filename);
            }
            // processing header
            gchar **sp = g_strsplit(&(buffer[line_from]), " ", 3);
            filename = g_strdup(sp[1]);
            // detecting file size reported on the header
            file_size_from_stream = g_ascii_strtoull(sp[2], NULL, 10);
            g_strfreev(sp);

            // sending previous file for processing
            real_filename = g_build_filename(directory, filename, NULL);
            if (file)
              fclose(file);
            if (previous_filename)
            {
              process_filename_push(previous_filename);
              previous_filename = NULL;
            }
            if (g_file_test(real_filename, G_FILE_TEST_EXISTS))
            {
              if (no_stream)
              {
                if (total_size > 0)
                  m_critical("Different file size in %s. Should be: 0 | Written: %d", filename, total_size);
                process_filename_push(filename);
              }
              else
              {
                g_warning("Stream Thread: File %s exists in datadir, we are not replacing", real_filename);
                file = NULL;
              }
            }
            else
            {
              if (no_stream)
              {
                m_critical("File %s not found in backup dir when using NO_STREAM.", filename);
              }
              file = g_fopen(real_filename, "w");
            }
            if (!has_mydumper_suffix(filename))
            {
              g_debug("Not a mydumper file: %s", filename);
            }
            pos++;
            continue;
          }
          // this was a common line, flushing to disk
          flush(buffer, initial_pos, line_end - 1, file, &total_size);
          continue;
        }
        else
        {
          // It reached end of buffer
          //
          // this data doesn't end with new line
          // but we need to check if starts with --

          if (line_end - line_from >= 4)
          {
            // In the buffer remains more than 4 chars
            if (g_str_has_prefix(&(buffer[line_from]), "\n-- "))
            {
              // It could be a header, so we copied to the begining of the buffer
              diff = buffer_len - initial_pos;
              memmove(buffer, &(buffer[initial_pos]), diff);
              // diff remains set to do not overwrite the buffer
            }
            else
            {
              // it is safe to flush it all the content of the buffer
              flush(buffer, initial_pos, line_end - 1, file, &total_size);
              diff = 0;
              // the buffer will start empty
            }
          }
          else
          {
            gchar *tmp = g_strndup(&(buffer[line_from]), line_end - line_from >= 4 ? 4 : line_end - line_from);
            //          g_message("TMP: |%s| %c", tmp, tmp[0]);
            if (strlen(tmp) >= 1 && g_strstr_len("\n-- ", -1, tmp) != NULL)
            {
              // we need to move to the begining of the buffer and reprocess
              //              g_message("Coping data %d %d: %s", initial_pos,  buffer_len, &(buffer[initial_pos])  );
              diff = buffer_len - initial_pos;
              memmove(buffer, &(buffer[initial_pos]), diff);
              //              g_message("After copy data: %s | new len should be: %d", buffer , diff);
            }
            else
            {
              flush(buffer, initial_pos, line_end - 1, file, &total_size);
              diff = 0;
            }
            g_free(tmp);
          }
          goto read_more;
        }

        g_error("This should not happen");
      }
    }
  }
  if (file)
    fclose(file);
  if (!no_stream && filename)
    process_filename_push(filename);
  g_free(filename);
  process_filename_queue_end();
  return NULL;
}
