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

        Authors:    Domas Mituzas, Facebook ( domas at fb dot com )
                    Mark Leith, Oracle Corporation (mark dot leith at oracle dot com)
                    Andrew Hutchings, MariaDB Foundation (andrew at mariadb dot org)
                    Max Bubenick, Percona RDBA (max dot bubenick at percona dot com)
                    David Ducos, Percona (david dot ducos at percona dot com)
*/

#include <errno.h>
#include <gio/gio.h>
#include <glib.h>
#include <glib/gstdio.h>
#include <mysql.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/ioctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include "mydumper/mydumper_common.h"

#include "mydumper/mydumper.h"
#include "mydumper/mydumper_arguments.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_start_dump.h"
#include "mydumper/mydumper_stream.h"

gboolean compact = FALSE;
guint    table_number = 0;
guint    server_version = 0;
GString *headers;

static GMutex     *ref_table_mutex = NULL;
static GHashTable *ref_table = NULL;

const char *routine_type[] = {"FUNCTION", "PROCEDURE", "PACKAGE", "PACKAGE BODY"};
guint       nroutines = 4;

void initialize_common()
{
  ref_table_mutex = g_mutex_new();
  ref_table = g_hash_table_new_full(g_str_hash, g_str_equal, &g_free, &g_free);
}

void free_common()
{
  g_mutex_lock(ref_table_mutex);
  g_hash_table_destroy(ref_table);
  ref_table = NULL;
  g_mutex_unlock(ref_table_mutex);
  g_mutex_free(ref_table_mutex);
  ref_table_mutex = NULL;
}

char *determine_filename(char *table)
{
  // https://stackoverflow.com/questions/11794144/regular-expression-for-valid-filename
  // We might need to define a better filename alternatives
  // Perf: Use strchr instead of g_strstr_len for single character search (SIMD optimized)
  if (!masquerade_filename && check_filename_regex(table) && !strchr(table, '.') && !g_str_has_prefix(table, "mydumper_"))
    return newline_protect(table);
  else
  {
    char *r = g_strdup_printf("mydumper_%d", table_number);
    table_number++;
    return r;
  }
}

gchar *get_ref_table(gchar *k)
{
  g_mutex_lock(ref_table_mutex);
  gchar *val = g_hash_table_lookup(ref_table, k);
  if (val == NULL)
  {
    char *t = g_strdup(k);
    val = determine_filename(t);
    g_hash_table_insert(ref_table, t, val);
  }
  g_mutex_unlock(ref_table_mutex);
  return val;
}

char *escape_string(MYSQL *conn, char *str)
{
  // Perf: Cache strlen result - called 2x in original code
  // This function is called for every non-numeric column during dump
  gulong len = strlen(str);
  char  *r = g_new(char, len * 2 + 1);
  mysql_real_escape_string(conn, r, str, len);
  return r;
}

gchar *build_schema_table_filename(char *database, char *table, const char *suffix)
{
  return common_build_schema_table_filename(dump_directory, database, table, suffix);
}

gchar *build_schema_filename(const char *database, const char *suffix)
{
  GString *filename = g_string_sized_new(20);
  g_string_append_printf(filename, "%s-%s.sql", database, suffix);
  gchar *r = g_build_filename(dump_directory, filename->str, NULL);
  g_string_free(filename, TRUE);
  return r;
}

gchar *build_tablespace_filename()
{
  return g_build_filename(dump_directory, "all-schema-create-tablespace.sql", NULL);
  ;
}

gchar *build_meta_filename(char *database, char *table, const char *suffix)
{
  GString *filename = g_string_sized_new(20);
  if (table != NULL)
    g_string_append_printf(filename, "%s.%s-%s", database, table, suffix);
  else
    g_string_append_printf(filename, "%s-%s", database, suffix);
  gchar *r = g_build_filename(dump_directory, filename->str, NULL);
  g_string_free(filename, TRUE);
  return r;
}

// CHARACTER_SET_RESULTS of the connections, NULL when mydumper does not set it
gchar *character_set_results = NULL;

static void set_character_set_results(MYSQL *conn, const gchar *charset)
{
  gchar *query = g_strdup_printf("SET SESSION CHARACTER_SET_RESULTS = %s", charset);
  m_query_warning(conn, query, "Not able to set CHARACTER_SET_RESULTS", NULL);
  g_free(query);
}

// TRUE when the next results are in another character set, until
// restore_character_set_results()
gboolean change_character_set_results(MYSQL *conn, const gchar *charset)
{
  if (!character_set_results || !g_ascii_strcasecmp(charset, character_set_results))
    return FALSE;
  set_character_set_results(conn, charset);
  return TRUE;
}

void restore_character_set_results(MYSQL *conn)
{
  if (character_set_results)
    set_character_set_results(conn, character_set_results);
}

/*
 * The CREATE statement of views, triggers, routines and events is written after
 * set_charset(), in the character set of the client that created them. The
 * server only sends it like that without conversion.
 */
void set_charset(GString *statement, char *character_set, char *collation_connection)
{
  g_string_printf(statement,
      "SET @PREV_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT;\n");
  g_string_append(statement,
      "SET @PREV_CHARACTER_SET_RESULTS=@@CHARACTER_SET_RESULTS;\n");
  g_string_append(statement,
      "SET @PREV_COLLATION_CONNECTION=@@COLLATION_CONNECTION;\n");

  g_string_append_printf(statement, "SET character_set_client = %s;\n",
      character_set);
  g_string_append_printf(statement, "SET character_set_results = %s;\n",
      character_set);
  g_string_append_printf(statement, "SET collation_connection = %s;\n",
      collation_connection);
}

void restore_charset(GString *statement)
{
  g_string_append(statement,
      "SET character_set_client = @PREV_CHARACTER_SET_CLIENT;\n");
  g_string_append(statement,
      "SET character_set_results = @PREV_CHARACTER_SET_RESULTS;\n");
  g_string_append(statement,
      "SET collation_connection = @PREV_COLLATION_CONNECTION;\n");
}

// Triggers, routines and events run with the SQL_MODE of the session that
// created them, and the times of an event are in the TIME_ZONE of that session.
// They are not part of the CREATE statement, so they are set around it.
void set_object_variable(GString *statement, const gchar *variable, const gchar *value)
{
  g_string_append_printf(statement, "SET @PREV_%s=@@%s;\n", variable, variable);
  g_string_append_printf(statement, "SET %s='%s';\n", variable, value ? value : "");
}

void restore_object_variable(GString *statement, const gchar *variable)
{
  g_string_append_printf(statement, "SET %s=@PREV_%s;\n", variable, variable);
}

void clear_dump_directory(gchar *directory)
{
  GError *error = NULL;
  GDir   *dir = g_dir_open(directory, 0, &error);

  if (error)
  {
    g_critical("cannot open directory %s, %s\n", directory,
        error->message);
    errors++;
    return;
  }

  const gchar *filename = NULL;

  while ((filename = g_dir_read_name(dir)))
  {
    gchar *path = g_build_filename(directory, filename, NULL);
    if (g_unlink(path) == -1)
    {
      g_critical("error removing file %s (%d)\n", path, errno);
      errors++;
      return;
    }
    g_free(path);
  }

  g_dir_close(dir);
}

gboolean is_empty_dir(gchar *directory)
{
  GError *error = NULL;
  GDir   *dir = g_dir_open(directory, 0, &error);

  if (error)
  {
    g_critical("cannot open directory %s, %s\n", directory,
        error->message);
    errors++;
    return FALSE;
  }

  const gchar *filename = g_dir_read_name(dir);
  g_dir_close(dir);

  return filename ? FALSE : TRUE;
}

void set_transaction_isolation_level_repeatable_read(MYSQL *conn)
{
  m_query_critical(conn, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ", "Failed to set isolation level", NULL);
}

// Global Var used:
// - dump_directory
gchar *build_filename(char *database, char *table, guint64 part, guint sub_part, const gchar *extension, const gchar *second_extension)
{
  GString *filename = g_string_sized_new(20);
  sub_part == 0 ? g_string_append_printf(filename, "%s.%s.%05" G_GINT64_FORMAT ".%s%s%s", database, table, part, extension, second_extension != NULL ? "." : "", second_extension != NULL ? second_extension : "") : g_string_append_printf(filename, "%s.%s.%05" G_GINT64_FORMAT ".%05u.%s%s%s", database, table, part, sub_part, extension, second_extension != NULL ? "." : "", second_extension != NULL ? second_extension : "");
  gchar *r = g_build_filename(dump_directory, filename->str, NULL);
  g_string_free(filename, TRUE);
  return r;
}

gchar *build_sql_filename(char *database, char *table, guint64 part, guint sub_part)
{
  return build_filename(database, table, part, sub_part, SQL, NULL);
}

gchar *build_rows_filename(char *database, char *table, guint64 part, guint sub_part)
{
  return build_filename(database, table, part, sub_part, rows_file_extension, NULL);
}

unsigned long m_real_escape_string(MYSQL *conn, char *to, const gchar *from, unsigned long length)
{
  (void)conn;
  (void)to;
  (void)from;
  guint       to_length = 2 * length + 1;
  const char *to_start = to;
  const char *end, *to_end = to_start + (to_length ? to_length - 1 : 2 * length);
  ;
  int tmp_length = 0;
  for (end = from + length; from < end; from++)
  {
    char escape = 0;
    /*    if (use_mb_flag && (tmp_length = my_ismbchar(charset_info, from, end))) {
          if (to + tmp_length > to_end) {
            overflow = true;
            break;
          }
          while (tmp_length--) *to++ = *from++;
          from--;
          continue;
        }
    */
    /*
     *      If the next character appears to begin a multi-byte character, we
     *      escape that first byte of that apparent multi-byte character. (The
     *      character just looks like a multi-byte character -- if it were actually
     *      a multi-byte character, it would have been passed through in the test
     *      above.)
     *      Without this check, we can create a problem by converting an invalid
     *      multi-byte character into a valid one. For example, 0xbf27 is not
     *      a valid GBK character, but 0xbf5c is. (0x27 = ', 0x5c = \)
     *      */

    //    tmp_length = use_mb_flag ? my_mbcharlen_ptr(charset_info, from, end) : 0;

    if (tmp_length > 1)
      escape = *from;
    else
      switch (*from)
      {
        case 0: /* Must be escaped for 'mysql' */
          escape = '0';
          break;
        case '\n': /* Must be escaped for logs */
          escape = 'n';
          break;
        case '\r':
          escape = 'r';
          break;
        case '\\':
          escape = '\\';
          break;
        case '\'':
          escape = '\'';
          break;
        case '"': /* Better safe than sorry */
          escape = '"';
          break;
        case '\032': /* This gives problems on Win32 */
          escape = 'Z';
          break;
      }
    if (escape)
    {
      if (to + 2 > to_end)
      {
        //        overflow = true;
        break;
      }
      *to++ = *fields_escaped_by;
      *to++ = escape;
    }
    else
    {
      if (to + 1 > to_end)
      {
        //        overflow = true;
        break;
      }
      *to++ = *from;
    }
  }
  *to = 0;

  return  // overflow ? (size_t)-1 :
      (size_t)(to - to_start);
}

// SIMD-optimized escape function using memchr
// memchr is SIMD-optimized in glibc (SSE4.2/AVX2) and musl (word-at-a-time)
// This avoids the allocation and works backwards to insert escapes in-place
void m_escape_char_with_char(gchar needle, gchar repl, gchar *str, unsigned long length)
{
  if (length == 0)
    return;

  // Count how many escapes we need to insert using memchr (SIMD-optimized)
  unsigned long escape_count = 0;
  const gchar  *scan = str;
  const gchar  *end = str + length;
  while (scan < end)
  {
    const gchar *found = memchr(scan, needle, end - scan);
    if (!found)
      break;
    escape_count++;
    scan = found + 1;
  }

  // Fast path: no escapes needed
  if (escape_count == 0)
  {
    str[length] = '\0';
    return;
  }

  // Work backwards: final length = original + escape_count
  // Each needle becomes: repl + needle (2 chars instead of 1)
  unsigned long new_length = length + escape_count;
  gchar        *write_ptr = str + new_length;
  *write_ptr = '\0';  // Null terminate

  const gchar *read_ptr = str + length - 1;
  write_ptr--;

  // Copy backwards, inserting escape chars as we go
  while (read_ptr >= str)
  {
    *write_ptr = *read_ptr;
    if (*read_ptr == needle)
    {
      write_ptr--;
      *write_ptr = repl;
    }
    write_ptr--;
    read_ptr--;
  }
}

// SIMD-optimized replace function using memchr
// memchr scans 16-32 bytes at a time on modern CPUs
void m_replace_char_with_char(gchar needle, gchar repl, gchar *str, unsigned long length)
{
  if (length == 0)
    return;

  gchar       *ptr = str;
  const gchar *end = str + length;

  // Use memchr to jump to each needle location
  while (ptr < end)
  {
    gchar *found = memchr(ptr, needle, end - ptr);
    if (!found)
      break;
    *found = repl;
    ptr = found + 1;
  }
}

// SHOW TABLE STATUS of the current database, or of database, of every table
// or of table. With --use-information-schema, for the servers that do not
// have it, the same columns come from information_schema.TABLES: a view has
// no engine and VIEW as comment, as SHOW TABLE STATUS reports it
gchar *build_show_table_status_query(const gchar *database, const gchar *table)
{
  GString *query = g_string_new(NULL);
  if (!use_information_schema)
  {
    g_string_append(query, "SHOW TABLE STATUS");
    if (database)
      g_string_append_printf(query, " FROM %s%s%s", identifier_quote_character_str, database, identifier_quote_character_str);
    if (table)
      g_string_append_printf(query, " LIKE '%s'", table);
    return g_string_free(query, FALSE);
  }
  g_string_append(query,
      "SELECT TABLE_NAME AS Name, IF(TABLE_TYPE = 'VIEW', NULL, ENGINE) AS Engine, TABLE_ROWS AS `Rows`, "
      "TABLE_COLLATION AS Collation, IF(TABLE_TYPE = 'VIEW', 'VIEW', TABLE_COMMENT) AS Comment "
      "FROM information_schema.TABLES WHERE TABLE_SCHEMA = ");
  if (database)
    g_string_append_printf(query, "'%s'", database);
  else
    g_string_append(query, "DATABASE()");
  if (table)
    g_string_append_printf(query, " AND TABLE_NAME LIKE '%s'", table);
  return g_string_free(query, FALSE);
}

void determine_show_table_status_columns(MYSQL_RES *result, guint *ecol, guint *ccol, guint *collcol, guint *rowscol)
{
  MYSQL_FIELD *fields = mysql_fetch_fields(result);
  guint        i = 0;
  for (i = 0; i < mysql_num_fields(result); i++)
  {
    if (!strcasecmp(fields[i].name, "Engine"))
      *ecol = i;
    else if (!strcasecmp(fields[i].name, "Comment"))
      *ccol = i;
    else if (!strcasecmp(fields[i].name, "Collation"))
      *collcol = i;
    else if (!strcasecmp(fields[i].name, "Rows"))
      *rowscol = i;
  }
  g_assert(*ecol > 0);
  g_assert(*ccol > 0);
  g_assert(*collcol > 0);
}

gboolean determine_explain_columns(MYSQL_RES *result, guint *rowscol)
{
  MYSQL_FIELD *fields = mysql_fetch_fields(result);
  guint        i = 0;
  gboolean     rows_column_found = FALSE;
  for (i = 0; i < mysql_num_fields(result); i++)
  {
    if (!strcasecmp(fields[i].name, "rows") ||
        !strcasecmp(fields[i].name, "estRows"))
    {  // estRows is used by TiDB
      *rowscol = i;
      rows_column_found = TRUE;
    }
  }
  return rows_column_found;
}

void determine_charset_and_coll_columns_from_show(MYSQL_RES *result, guint *charcol, guint *collcol)
{
  *charcol = 0, *collcol = 0;
  MYSQL_FIELD *fields = mysql_fetch_fields(result);
  guint        i = 0;
  for (i = 0; i < mysql_num_fields(result); i++)
  {
    if (!strcasecmp(fields[i].name, "character_set_client"))
      *charcol = i;
    else if (!strcasecmp(fields[i].name, "collation_connection"))
      *collcol = i;
  }
  g_assert(*charcol > 0);
  g_assert(*collcol > 0);
}

// --header-set: the SET statements written in the header of the .sql files,
// after SET NAMES (--set-names). Each item is VARIABLE=VALUE, written as
// given, or a bare VARIABLE, written with the value read_header_set_value()
// gives it. Not given, the default is
// FOREIGN_KEY_CHECKS=0,SQL_MODE,TIME_ZONE, without SQL_MODE with --compact
// and without TIME_ZONE with --skip-tz-utc, and limited to what each kind of
// server got before: TIME_ZONE only on TiDB, no TIME_ZONE on the servers that
// are neither MySQL-like nor TiDB (ClickHouse).
static gboolean header_set_given = FALSE;
static GList   *header_set_list = NULL;
// struct header_set_item, once resolve_header_set() ran
static GList *header_set_items = NULL;

struct header_set_item
{
  gchar *name;
  gchar *value;
};

static gboolean is_variable_name(const gchar *name)
{
  if (*name == '\0')
    return FALSE;
  for (const gchar *c = name; *c; c++)
    if (!g_ascii_isalnum(*c) && *c != '_' && *c != '.')
      return FALSE;
  return TRUE;
}

// Splits on the commas that are not inside quotes: SQL_MODE='A,B' is one item
static GList *split_header_set(const gchar *value)
{
  GList   *items = NULL;
  GString *item = g_string_new(NULL);
  gchar    quote = '\0';
  for (const gchar *c = value;; c++)
  {
    if (*c == '\0' || (*c == ',' && quote == '\0'))
    {
      gchar *stripped = g_strstrip(g_strdup(item->str));
      if (*stripped != '\0')
        items = g_list_append(items, stripped);
      else
        g_free(stripped);
      g_string_set_size(item, 0);
      if (*c == '\0')
        break;
      continue;
    }
    if (quote == '\0' && (*c == '\'' || *c == '"' || *c == '`'))
      quote = *c;
    else if (*c == quote)
      quote = '\0';
    g_string_append_c(item, *c);
  }
  g_string_free(item, TRUE);
  return items;
}

gboolean set_header_set(const gchar *value, GError **error)
{
  GList *items = split_header_set(value ? value : "");
  for (GList *l = items; l != NULL; l = l->next)
  {
    gchar   *item = l->data;
    gchar   *equal = strchr(item, '=');
    gchar   *name = equal ? g_strstrip(g_strndup(item, equal - item)) : g_strdup(item);
    gboolean valid = is_variable_name(name) && (!equal || *g_strstrip(equal + 1) != '\0');
    g_free(name);
    if (!valid)
    {
      g_set_error(error, G_OPTION_ERROR, G_OPTION_ERROR_BAD_VALUE,
          "--header-set: '%s' is not VARIABLE nor VARIABLE=VALUE", item);
      g_list_free_full(items, g_free);
      return FALSE;
    }
  }
  // A later --header-set, like the one of a per-product section, replaces it
  g_list_free_full(header_set_list, g_free);
  header_set_list = items;
  header_set_given = TRUE;
  return TRUE;
}

GList *get_header_set_list()
{
  return header_set_list;
}

static GList *default_header_set()
{
  GList *items = NULL;
  if (get_product() != SERVER_TYPE_TIDB)
  {
    items = g_list_append(items, g_strdup("FOREIGN_KEY_CHECKS=0"));
    if (!compact)
      items = g_list_append(items, g_strdup("SQL_MODE"));
  }
  if (!skip_tz && (is_mysql_like() || get_product() == SERVER_TYPE_TIDB))
    items = g_list_append(items, g_strdup("TIME_ZONE"));
  return items;
}

static gboolean is_number(const gchar *value)
{
  const gchar *c = value;
  if (*c == '-')
    c++;
  if (!g_ascii_isdigit(*c))
    return FALSE;
  for (; *c; c++)
    if (!g_ascii_isdigit(*c) && *c != '.')
      return FALSE;
  return TRUE;
}

// The value of a bare VARIABLE:
// - SQL_MODE: the sql_mode mydumper prepares for the backup, the one
//   detect_sql_mode() adjusts (adds NO_AUTO_VALUE_ON_ZERO, removes
//   NO_BACKSLASH_ESCAPES, PIPES_AS_CONCAT, NO_KEY_OPTIONS, NO_TABLE_OPTIONS,
//   NO_FIELD_OPTIONS, STRICT_TRANS_TABLES, NO_ZERO_IN_DATE, NO_ZERO_DATE and
//   TRADITIONAL, keeps ORACLE, which the session drops) or the SQL_MODE of
//   [mydumper_session_variables]. It is not read from the session
// - TIME_ZONE: '+00:00', the one of the sessions that read the data, unless
//   --skip-tz-utc, then the session time zone
// - any other: SELECT @@SESSION.<var> on the main connection, which has the
//   session variables applied
static gchar *read_header_set_value(MYSQL *conn, const gchar *name)
{
  // Without a SQL_MODE (not detected), none is written, as before --header-set
  if (!g_ascii_strcasecmp(name, "SQL_MODE"))
    return g_strdup(sql_mode);
  if (!g_ascii_strcasecmp(name, "TIME_ZONE") && !skip_tz)
    return g_strdup("'+00:00'");
  if (conn == NULL)
    return NULL;
  // A server that can not report it (ClickHouse) does not stop the dump
  gchar     *query = g_strdup_printf("SELECT @@SESSION.%s", name);
  MYSQL_RES *res = m_store_result(conn, query, NULL, NULL);
  g_free(query);
  if (res == NULL)
    g_warning("--header-set: can not read %s, it is not written in the header - ERROR %u: %s", name, mysql_errno(conn), mysql_error(conn));
  gchar    *value = NULL;
  MYSQL_ROW row = res ? mysql_fetch_row(res) : NULL;
  if (row)
  {
    if (row[0] == NULL)
      value = g_strdup("NULL");
    else if (is_number(row[0]))
      value = g_strdup(row[0]);
    else
    {
      GString *quoted = g_string_new("'");
      for (const gchar *c = row[0]; *c; c++)
      {
        if (*c == '\'' || *c == '\\')
          g_string_append_c(quoted, *c);
        g_string_append_c(quoted, *c);
      }
      g_string_append_c(quoted, '\'');
      value = g_string_free(quoted, FALSE);
    }
  }
  else if (res)
    g_warning("--header-set: %s has no value, it is not written in the header", name);
  if (res)
    mysql_free_result(res);
  return value;
}

void resolve_header_set(MYSQL *conn)
{
  GList *list = header_set_given ? header_set_list : default_header_set();
  for (GList *l = list; l != NULL; l = l->next)
  {
    const gchar            *item = l->data;
    const gchar            *equal = strchr(item, '=');
    struct header_set_item *hsi = g_new0(struct header_set_item, 1);
    if (equal)
    {
      hsi->name = g_strstrip(g_strndup(item, equal - item));
      hsi->value = g_strstrip(g_strdup(equal + 1));
    }
    else
    {
      hsi->name = g_strdup(item);
      hsi->value = read_header_set_value(conn, item);
    }
    if (hsi->value == NULL)
    {
      g_free(hsi->name);
      g_free(hsi);
      continue;
    }
    header_set_items = g_list_append(header_set_items, hsi);
  }
  if (!header_set_given)
    g_list_free_full(list, g_free);
}

void initialize_header_in_gstring(GString *_headers, gchar *charset)
{
  // The version comments of the statements written before --header-set
  gboolean version_comments = is_mysql_like() || get_product() == SERVER_TYPE_TIDB;
  g_string_set_size(_headers, 0);
  if (is_mysql_like() && charset)
    g_string_printf(_headers, "/*!40101 SET NAMES %s*/;\n", charset);
  for (GList *l = header_set_items; l != NULL; l = l->next)
  {
    struct header_set_item *hsi = l->data;
    if (version_comments && !g_ascii_strcasecmp(hsi->name, "FOREIGN_KEY_CHECKS"))
      g_string_append_printf(_headers, "/*!40014 SET FOREIGN_KEY_CHECKS=%s*/;\n", hsi->value);
    else if (version_comments && !g_ascii_strcasecmp(hsi->name, "SQL_MODE"))
      g_string_append_printf(_headers, "/*!40101 SET SQL_MODE=%s*/;\n", hsi->value);
    else if (version_comments && !g_ascii_strcasecmp(hsi->name, "TIME_ZONE"))
      g_string_append_printf(_headers, "/*!40103 SET TIME_ZONE=%s */;\n", hsi->value);
    else
      g_string_append_printf(_headers, "SET %s=%s;\n", hsi->name, hsi->value);
  }
}

void initialize_sql_statement(GString *statement)
{
  g_string_printf(statement, "%s", headers->str);
}

void initialize_headers()
{
  headers = g_string_sized_new(100);
  initialize_header_in_gstring(headers, set_names_in_file_by_default);
}

void set_tidb_snapshot(MYSQL *conn)
{
  gchar *query = g_strdup_printf("SET SESSION tidb_snapshot = '%s'", tidb_snapshot);
  m_query_critical(conn, query, "Failed to set tidb_snapshot (It could be related to https://github.com/pingcap/tidb/issues/8887)", NULL);
  g_free(query);
}

guint64 my_pow_two_plus_prev(guint64 prev, guint max)
{
  guint64 r = 1;
  guint   i = 0;
  for (i = 1; i < max; i++)
  {
    r *= 2;
  }
  return r + prev;
}

guint parse_rows_per_chunk(const gchar *rows_p_chunk, guint64 *min, guint64 *start, guint64 *max, const gchar *message)
{
  if (rows_p_chunk[0] == '-')
  {
    return 0;
  }
  gchar **split = g_strsplit(rows_p_chunk, ":", 0);
  guint   len = g_strv_length(split);
  switch (len)
  {
    case 0:
      g_critical("%s", message);
      break;
    case 1:
      *start = strtol(split[0], NULL, 10);
      *min = *start;
      *max = *start;
      break;
    case 2:
      *min = strtol(split[0], NULL, 10);
      *start = strtol(split[1], NULL, 10);
      *max = *start;
      break;
    default:
      *min = strtol(split[0], NULL, 10);
      *start = strtol(split[1], NULL, 10);
      *max = strtol(split[2], NULL, 10);
      break;
  }
  g_strfreev(split);
  return len;
}

gboolean m_pstrstr(char **str_list, const gchar *needle)
{
  if (str_list)
  {
    guint i = 0;
    for (i = 0; str_list[i] != NULL; i++)
    {
      if (!g_ascii_strcasecmp(str_list[i], needle))
        return TRUE;
    }
  }
  return FALSE;
}
