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

#include <glib.h>
#include <mysql.h>
#include <string.h>
#include <zlib.h>

#include "common.h"

#include "checksum.h"
#include "checksum_view_normalize.h"
#include "server_detect.h"
#include "logging.h"

enum checksum_modes checksum_mode = CHECKSUM_WARN;  // Issue #1975: Warn by default instead of fail

gboolean dump_checksums = FALSE;
gboolean data_checksums = FALSE;
gboolean schema_checksums = TRUE;  // Issue #1975: Enable schema checksums by default
gboolean routine_checksums = FALSE;

gboolean skip_database_checksums = FALSE;
gboolean skip_data_checksums = FALSE;
gboolean skip_table_checksums = FALSE;
gboolean skip_index_checksums = FALSE;
gboolean skip_view_checksums = FALSE;
gboolean skip_trigger_checksums = FALSE;
gboolean skip_routine_checksums = FALSE;
gboolean skip_event_checksums = FALSE;

GOptionEntry common_checksum_entries[] = {
    {"checksum-all", 'M', 0, G_OPTION_ARG_NONE, &dump_checksums,
        "Enables checksums for all elements", NULL},
    {"data-checksums", 0, 0, G_OPTION_ARG_NONE, &data_checksums,
        "Enables table checksums with the data", NULL},
    {"schema-checksums", 0, 0, G_OPTION_ARG_NONE, &schema_checksums,
        "Enables schema, table, indexes and view creation checksums. "
        "(Defaults to on; use --no-schema-checksums to disable)",
        NULL},
    {"no-schema-checksums", 0, G_OPTION_FLAG_REVERSE, G_OPTION_ARG_NONE, &schema_checksums,
        "Disables schema, table and view creation checksums", NULL},
    {"routine-checksums", 0, 0, G_OPTION_ARG_NONE, &routine_checksums,
        "Enables triggers, functions and routines checksums.", NULL},
    {"skip-database-checksums", 0, 0, G_OPTION_ARG_NONE, &skip_database_checksums,
        "Disables checksums over the schema of the database", NULL},
    {"skip-data-checksums", 0, 0, G_OPTION_ARG_NONE, &skip_data_checksums,
        "Disables checksums over the data of the table.", NULL},
    {"skip-table-checksums", 0, 0, G_OPTION_ARG_NONE, &skip_table_checksums,
        "Disables checksums over the table schema", NULL},
    {"skip-index-checksums", 0, 0, G_OPTION_ARG_NONE, &skip_index_checksums,
        "Disables checksums over the indexes of the table", NULL},
    {"skip-view-checksums", 0, 0, G_OPTION_ARG_NONE, &skip_view_checksums,
        "Disables checksums over the schema of the view", NULL},
    {"skip-trigger-checksums", 0, 0, G_OPTION_ARG_NONE, &skip_trigger_checksums,
        "Disables checksums over the triggers of the table or the database.", NULL},
    {"skip-routine-checksums", 0, 0, G_OPTION_ARG_NONE, &skip_routine_checksums,
        "Disables checksums over the functions and store procedures.", NULL},
    {"skip-event-checksums", 0, 0, G_OPTION_ARG_NONE, &skip_event_checksums,
        "Disables checksums over the events.", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

void initilize_checksum()
{
  if (dump_checksums)
  {
    data_checksums = TRUE;
    schema_checksums = TRUE;
    routine_checksums = TRUE;
  }
  if (data_checksums && skip_data_checksums)
    m_error("Incompatible settings data checksums are enable and disable at the same time.");
}

static char *generic_checksum(MYSQL *conn, const gchar *query_template, ...)
{
  va_list args;
  va_start(args, query_template);
  int           column_number = va_arg(args, int);
  char         *query = g_strdup_vprintf(query_template, args);
  gchar        *database = va_arg(args, gchar *);
  gchar        *table = va_arg(args, gchar *);
  struct M_ROW *mr = m_store_result_single_row(conn, query, "Error dumping checksum (%s.%s)", database, table);
  g_free(query);
  char *r = NULL;
  if (mr)
  {
    // LOWER() does nothing on a binary string, and CONV() returns one when
    // the connection character set is binary, which depends on the last
    // SET NAMES of the thread (--set-names): lowercase the hex digits here
    if (mr->row && mr->row[column_number])
      r = g_ascii_strdown(mr->row[column_number], -1);
    m_store_result_row_free(mr);
  }
  va_end(args);
  return r;
}

char *checksum_table(MYSQL *conn, char *database, char *table)
{
  return generic_checksum(conn,
      "CHECKSUM TABLE `%s`.`%s`",
      1, database, table);
}

#define checksum_select_prefix "SELECT COALESCE(LOWER(CONV(BIT_XOR(CAST(CRC32(col) AS UNSIGNED)), 10, 16)), 0) AS crc FROM ("

char *checksum_table_structure(MYSQL *conn, char *database, char *table)
{
  /* MariaDB exposes JSON as LONGTEXT with a binary collation and JSON_VALID check. */
  if (get_product() == SERVER_TYPE_MARIADB &&
      (get_major() > 10 || (get_major() == 10 && get_secondary() >= 2)))
    return generic_checksum(conn,
        checksum_select_prefix
        "SELECT CONCAT_WS(' ', c.column_name, c.ordinal_position, "
        "CASE WHEN c.data_type='longtext' AND c.collation_name='utf8mb4_bin' AND EXISTS ("
        "SELECT 1 FROM information_schema.check_constraints AS cc "
        "WHERE cc.constraint_schema=c.table_schema AND cc.table_name=c.table_name "
        "AND BINARY cc.check_clause=BINARY CONCAT('json_valid(`', REPLACE(c.column_name, '`', '``'), '`)')) "
        "THEN 'json' ELSE c.data_type END) AS col, c.ordinal_position "
        "FROM information_schema.columns AS c WHERE c.table_schema='%s' AND c.table_name='%s' "
        ") AS a ORDER BY ordinal_position;",
        0, database, table);

  return generic_checksum(conn,
      checksum_select_prefix "SELECT CONCAT_WS(' ', column_name, ordinal_position, data_type) AS col, ordinal_position FROM information_schema.columns WHERE table_schema='%s' AND table_name='%s' ) AS a ORDER BY ordinal_position;",
      0, database, table);
}

/* Advance over one quoted SQL token, respecting the routine's creation mode. */
static const gchar *routine_quote_end(const gchar *p, gboolean no_backslash, gboolean ansi_quotes)
{
  gchar    quote = *p++;
  gboolean literal = quote == '\'' || (quote == '"' && !ansi_quotes);
  while (*p)
  {
    if (*p == '\\' && literal && !no_backslash && p[1])
      p += 2;
    else if (*p++ == quote)
    {
      if (*p != quote)
        return p;
      p++;
    }
  }
  return NULL;
}

/* SHOW CREATE emits the signature and each characteristic on separate lines.
 * Locate the body without relying on the lossy ROUTINE_DEFINITION field. */
static const gchar *routine_body(const gchar *sql, gboolean no_backslash, gboolean ansi_quotes)
{
  const gchar *p = sql;
  guint        depth = 0;
  gboolean     parameters_done = FALSE;
  while (*p)
  {
    if (*p == '\'' || *p == '"' || *p == '`')
    {
      p = routine_quote_end(p, no_backslash, ansi_quotes);
      if (!p)
        return NULL;
      continue;
    }
    if (*p == '(')
      depth++;
    else if (*p == ')' && depth && --depth == 0)
      parameters_done = TRUE;
    else if (*p == '\n' && parameters_done && !depth)
    {
      p++;
      break;
    }
    p++;
  }
  if (!parameters_done)
    return NULL;
  while (*p)
  {
    while (g_ascii_isspace(*p))
      p++;
    const gchar *characteristics[] = {"LANGUAGE SQL", "DETERMINISTIC", "NOT DETERMINISTIC",
        "CONTAINS SQL", "NO SQL", "READS SQL DATA", "MODIFIES SQL DATA",
        "SQL SECURITY DEFINER", "SQL SECURITY INVOKER", "COMMENT"};
    gboolean     characteristic = FALSE;
    for (guint i = 0; i < G_N_ELEMENTS(characteristics); i++)
    {
      gsize len = strlen(characteristics[i]);
      if (!g_ascii_strncasecmp(p, characteristics[i], len) && g_ascii_isspace(p[len]))
      {
        characteristic = TRUE;
        break;
      }
    }
    if (!characteristic)
      return *p ? p : NULL;
    while (*p && *p != '\n')
    {
      if (*p == '\'' || *p == '"' || *p == '`')
      {
        p = routine_quote_end(p, no_backslash, ansi_quotes);
        if (!p)
          return NULL;
      }
      else
        p++;
    }
  }
  return NULL;
}

static gchar *normalize_routine_definition(const gchar *sql, const gchar *mode)
{
  gboolean     no_backslash = strstr(mode, "NO_BACKSLASH_ESCAPES") != NULL;
  gboolean     ansi_quotes = strstr(mode, "ANSI_QUOTES") != NULL;
  const gchar *p = routine_body(sql, no_backslash, ansi_quotes);
  if (!p)
    return NULL;
  GString *normalized = g_string_new(NULL);
  while (*p)
  {
    const gchar *start = p;
    gboolean     ordinary_comment = FALSE;
    if (*p == '\'' || *p == '"' || *p == '`')
    {
      p = routine_quote_end(p, no_backslash, ansi_quotes);
      if (!p)
        goto invalid;
    }
    else if (*p == '#' || (p[0] == '-' && p[1] == '-' && g_ascii_isspace(p[2])))
    {
      ordinary_comment = TRUE;
      while (*p && *p != '\n')
        p++;
      if (*p)
        p++;
    }
    else if (p[0] == '/' && p[1] == '*')
    {
      ordinary_comment = p[2] != '!' && p[2] != '+' && !(p[2] == 'M' && p[3] == '!');
      const gchar *end = strstr(p + 2, "*/");
      if (!end)
        goto invalid;
      p = end + 2;
    }
    else if (g_ascii_isspace(*p))
    {
      while (g_ascii_isspace(*p))
        p++;
      if (*p)
        g_string_append_c(normalized, ' ');
      continue;
    }
    else
      p++;
    if (ordinary_comment)
    {
      /* The dump serializer adds a space before each newline, including comments. */
      while (start < p)
      {
        if (g_ascii_isspace(*start))
        {
          gboolean newline = FALSE;
          while (start < p && g_ascii_isspace(*start))
            newline |= *start++ == '\n';
          g_string_append_c(normalized, newline ? '\n' : ' ');
        }
        else
          g_string_append_c(normalized, *start++);
      }
    }
    else
      g_string_append_len(normalized, start, p - start);
  }
  return g_string_free(normalized, FALSE);
invalid:
  g_string_free(normalized, TRUE);
  return NULL;
}

static gchar *quote_routine_identifier(const gchar *name)
{
  gchar **parts = g_strsplit(name, "`", -1);
  gchar  *escaped = g_strjoinv("``", parts);
  gchar  *quoted = g_strdup_printf("`%s`", escaped);
  g_strfreev(parts);
  g_free(escaped);
  return quoted;
}

char *checksum_process_structure(MYSQL *conn, char *database, char *table)
{
  (void)table;
  GString *query = g_string_new("SELECT ROUTINE_TYPE, ROUTINE_NAME FROM information_schema.routines WHERE ROUTINE_SCHEMA=X'");
  for (const guchar *p = (const guchar *)database; *p; p++)
    g_string_append_printf(query, "%02x", *p);
  g_string_append(query, "' AND ROUTINE_TYPE IN ('PROCEDURE','FUNCTION') ORDER BY ROUTINE_TYPE, ROUTINE_NAME");
  MYSQL_RES *result = m_store_result_critical(conn, query->str, "Error listing routines for checksum (%s)", database);
  g_string_free(query, TRUE);
  if (!result)
    return NULL;

  gchar    *quoted_database = quote_routine_identifier(database);
  guint32   checksum = 0;
  gboolean  valid = TRUE;
  MYSQL_ROW row;
  while ((row = mysql_fetch_row(result)))
  {
    if (!row[0] || !row[1] || (strcmp(row[0], "PROCEDURE") && strcmp(row[0], "FUNCTION")))
    {
      valid = FALSE;
      break;
    }
    gchar        *quoted_name = quote_routine_identifier(row[1]);
    gchar        *show = g_strdup_printf("SHOW CREATE %s %s.%s", row[0], quoted_database, quoted_name);
    struct M_ROW *mr = m_store_result_single_row(conn, show, "Error reading routine for checksum (%s.%s)", database, row[1]);
    g_free(show);
    g_free(quoted_name);
    gchar *definition = NULL;
    if (mr && mr->row && mr->row[1] && mr->row[2])
      definition = normalize_routine_definition(mr->row[2], mr->row[1]);
    if (mr)
      m_store_result_row_free(mr);
    if (!definition)
    {
      valid = FALSE;
      break;
    }
    checksum ^= (guint32)crc32(0, (const Bytef *)definition, strlen(definition));
    g_free(definition);
  }
  g_free(quoted_database);
  mysql_free_result(result);
  return valid ? g_strdup_printf("%x", checksum) : NULL;
}

char *checksum_trigger_structure(MYSQL *conn, char *database, char *table)
{
  return generic_checksum(conn,
      checksum_select_prefix "SELECT REPLACE(REPLACE(REPLACE(REPLACE(ACTION_STATEMENT, CHAR(32), ''), CHAR(13), ''), CHAR(10), ''), CHAR(9), '') AS col FROM information_schema.triggers WHERE EVENT_OBJECT_SCHEMA='%s' AND EVENT_OBJECT_TABLE='%s') AS a;",
      0, database, table);
}

char *checksum_trigger_structure_from_database(MYSQL *conn, char *database, char *table)
{
  return generic_checksum(conn,
      checksum_select_prefix "SELECT REPLACE(REPLACE(REPLACE(REPLACE(ACTION_STATEMENT, CHAR(32), ''), CHAR(13), ''), CHAR(10), ''), CHAR(9), '') AS col, trigger_name FROM information_schema.triggers WHERE EVENT_OBJECT_SCHEMA='%s') AS a ORDER BY trigger_name;",
      0, database, table);
}

static gchar *normalize_view_definition(const gchar *definition, const gchar *database, gboolean no_backslash_escapes, gboolean ansi_quotes)
{
  GString     *normalized = g_string_new(NULL);
  const gchar *p = definition;
  while (*p)
  {
    const gchar *start = p;
    if (*p == '#' || (p[0] == '-' && p[1] == '-' && g_ascii_isspace(p[2])))
    {
      while (*p && *p != '\n')
        p++;
      g_string_append_len(normalized, start, p - start);
    }
    else if (p[0] == '/' && p[1] == '*')
    {
      const gchar *end = strstr(p + 2, "*/");
      p = end ? end + 2 : p + strlen(p);
      g_string_append_len(normalized, start, p - start);
    }
    else if (*p == '\'' || (*p == '"' && !ansi_quotes))
    {
      gchar quote = *p++;
      while (*p)
      {
        if (*p == '\\' && !no_backslash_escapes && p[1])
          p += 2;
        else if (*p++ == quote)
        {
          if (*p != quote)
            break;
          p++;
        }
      }
      g_string_append_len(normalized, start, p - start);
    }
    else if (*p == '`' || (*p == '"' && ansi_quotes) || g_ascii_isalnum(*p) || *p == '_' || *p == '$' || (guchar)*p >= 128)
    {
      gchar    quote = (*p == '`' || *p == '"') ? *p++ : 0;
      GString *identifier = g_string_new(NULL);
      gboolean closed = !quote;
      if (quote)
      {
        while (*p)
        {
          if (*p == quote)
          {
            p++;
            if (*p != quote)
            {
              closed = TRUE;
              break;
            }
          }
          g_string_append_c(identifier, *p++);
        }
      }
      else
        while (g_ascii_isalnum(*p) || *p == '_' || *p == '$' || (guchar)*p >= 128)
          g_string_append_c(identifier, *p++);
      const gchar *next = p;
      while (g_ascii_isspace(*next))
        next++;
      const gchar *previous = start;
      while (previous > definition && g_ascii_isspace(previous[-1]))
        previous--;
      /* Match complete qualifier tokens, not literals or identifier substrings. */
      if (closed && *next == '.' && (previous == definition || previous[-1] != '.') && !strcmp(identifier->str, database))
        p = next + 1;
      else
        g_string_append_len(normalized, start, p - start);
      g_string_free(identifier, TRUE);
    }
    else
      g_string_append_c(normalized, *p++);
  }
  return g_string_free(normalized, FALSE);
}

char *checksum_view_structure(MYSQL *conn, char *database, char *table)
{
  gchar *query = g_strdup_printf(
      "SELECT BINARY VIEW_DEFINITION, @@SESSION.sql_mode FROM information_schema.views WHERE TABLE_SCHEMA='%s' AND TABLE_NAME='%s'",
      database, table);
  struct M_ROW *mr = m_store_result_single_row(conn, query, "Error dumping checksum (%s.%s)", database, table);
  g_free(query);
  gchar *checksum = NULL;
  if (mr && mr->row && mr->row[0] && mr->row[1])
  {
    gchar *definition = normalize_view_definition(mr->row[0], database,
        strstr(mr->row[1], "NO_BACKSLASH_ESCAPES") != NULL,
        strstr(mr->row[1], "ANSI_QUOTES") != NULL);
    gchar *expressions = normalize_view_expressions(definition,
        strstr(mr->row[1], "NO_BACKSLASH_ESCAPES") != NULL,
        strstr(mr->row[1], "ANSI_QUOTES") != NULL,
        strstr(mr->row[1], "HIGH_NOT_PRECEDENCE") != NULL || strstr(mr->row[1], "PIPES_AS_CONCAT") != NULL);
    g_free(definition);
    definition = expressions;
    /* A binary hex literal preserves definition bytes and needs no SQL escaping. */
    GString *crc_query = g_string_new("SELECT LOWER(CONV(CRC32(X'");
    for (const guchar *p = (const guchar *)definition; *p; p++)
      g_string_append_printf(crc_query, "%02x", *p);
    g_string_append(crc_query, "'), 10, 16))");
    checksum = generic_checksum(conn, crc_query->str, 0, database, table);
    g_string_free(crc_query, TRUE);
    g_free(definition);
  }
  if (mr)
    m_store_result_row_free(mr);
  return checksum;
}

char *checksum_database_defaults(MYSQL *conn, char *database, char *table)
{
  return generic_checksum(conn,
      checksum_select_prefix "SELECT concat(DEFAULT_CHARACTER_SET_NAME,DEFAULT_COLLATION_NAME) AS col FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='%s') AS a;",
      0, database, table);
}

char *checksum_table_indexes(MYSQL *conn, char *database, char *table)
{
  return generic_checksum(conn,
      checksum_select_prefix "SELECT CONCAT_WS(' ', INDEX_NAME,SEQ_IN_INDEX,COLUMN_NAME,NON_UNIQUE,COALESCE(SUB_PART,0)) AS col, INDEX_NAME,SEQ_IN_INDEX,COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA='%s' AND TABLE_NAME='%s' ) A ORDER BY col",
      0, database, table);
}

char *checksum_events_structure_from_database(MYSQL *conn, char *database, char *table)
{
  return generic_checksum(conn,
      checksum_select_prefix "SELECT REPLACE(REPLACE(REPLACE(REPLACE(EVENT_DEFINITION, CHAR(32), ''), CHAR(13), ''), CHAR(10), ''), CHAR(9), '') AS col, EVENT_NAME FROM information_schema.events WHERE EVENT_SCHEMA='%s') AS a ORDER BY EVENT_NAME;",
      0, database, table);
}

gboolean should_write_database_checksum(struct database_level_checksum *database_checksum)
{
  return (!database_checksum->skip_schema && database_checksum->schema) ||
         (!database_checksum->skip_routine && database_checksum->routine) ||
         (!database_checksum->skip_event && database_checksum->event) ||
         (!database_checksum->skip_trigger && database_checksum->trigger);
}

void write_database_checksum(FILE *mdfile, struct database_level_checksum *database_checksum)
{
  if (!database_checksum->skip_schema && database_checksum->schema)
    fprintf(mdfile, "%s = %s\n", "schema_checksum", database_checksum->schema);
  if (!database_checksum->skip_routine && database_checksum->routine)
    fprintf(mdfile, "%s = %s\n", "routines_checksum", database_checksum->routine);
  if (!database_checksum->skip_event && database_checksum->event)
    fprintf(mdfile, "%s = %s\n", "events_checksum", database_checksum->event);
  if (!database_checksum->skip_trigger && database_checksum->trigger)
    fprintf(mdfile, "%s = %s\n", "triggers_checksum", database_checksum->trigger);
}

static inline gboolean
emit_checksum_event(GLogLevelFlags level, const char *status, const char *scope, const char *checksum_type, const char *_db, const char *_table, const char *expected_checksum, const char *actual_checksum)
{
  if (!machine_log_json_enabled())
  {
    return TRUE;
  }

  machine_log_event(G_LOG_DOMAIN, level,
      "MESSAGE", "checksum verification",
      "EVENT", "checksum_check",
      "PHASE", "checksum",
      "STATUS", status,
      "SCOPE", scope,
      "CHECKSUM_TYPE", checksum_type,
      "DB", _db != NULL ? _db : "",
      "TABLE", _table != NULL ? _table : "",
      "EXPECTED_CHECKSUM", expected_checksum != NULL ? expected_checksum : "",
      "ACTUAL_CHECKSUM", actual_checksum != NULL ? actual_checksum : "",
      "MODE", checksum_mode == CHECKSUM_FAIL ? "fail" : checksum_mode == CHECKSUM_WARN ? "warn"
                                                                                       : "skip",
      "RETRYABLE", "false",
      "FATAL", level == G_LOG_LEVEL_CRITICAL ? "true" : "false",
      NULL);
  return TRUE;
}

static inline gboolean
checksum_template(const char *dbt_checksum, const char *checksum, const char *err_templ, const char *info_templ, const char *message, const char *_db, const char *_table, const char *scope, const char *checksum_type)
{
  g_assert(checksum_mode != CHECKSUM_SKIP);
  emit_checksum_event(G_LOG_LEVEL_MESSAGE, "started", scope, checksum_type, _db, _table,
      dbt_checksum, checksum);
  if (dbt_checksum && !checksum)
  {
    GLogLevelFlags level = checksum_mode == CHECKSUM_WARN ? G_LOG_LEVEL_WARNING : G_LOG_LEVEL_CRITICAL;
    emit_checksum_event(level, "failed", scope, checksum_type, _db, _table, dbt_checksum, checksum);
    g_log(G_LOG_DOMAIN, level, "%s could not be computed for %s%s%s (expected %s)",
        message, _db, _table ? "." : "", _table ? _table : "", dbt_checksum);
    return FALSE;
  }
  if (dbt_checksum && checksum && g_ascii_strcasecmp(dbt_checksum, checksum))
  {
    emit_checksum_event(checksum_mode == CHECKSUM_WARN ? G_LOG_LEVEL_WARNING : G_LOG_LEVEL_CRITICAL,
        "failed", scope, checksum_type, _db, _table, dbt_checksum, checksum);
    if (_table)
    {
      if (checksum_mode == CHECKSUM_WARN)
        g_warning(err_templ, message, _db, _table, checksum, dbt_checksum);
      else
        g_critical(err_templ, message, _db, _table, checksum, dbt_checksum);
    }
    else
    {
      if (checksum_mode == CHECKSUM_WARN)
        g_warning(err_templ, message, _db, checksum, dbt_checksum);
      else
        g_critical(err_templ, message, _db, checksum, dbt_checksum);
    }
    return FALSE;
  }
  else
  {
    emit_checksum_event(G_LOG_LEVEL_MESSAGE, "finished", scope, checksum_type, _db, _table,
        dbt_checksum, checksum);
    g_message(info_templ, message, _db, _table);
  }
  return TRUE;
}

static gboolean checksum_database_template(gchar *target_database, gchar *source_checksum, MYSQL *conn, const gchar *message, const gchar *checksum_type, gchar *fun(MYSQL *, gchar *, gchar *))
{
  const char *target_checksum = fun(conn, target_database, NULL);
  return checksum_template(source_checksum, target_checksum,
      "%s mismatch found for %s: got %s, expecting %s",
      "%s confirmed for %s", message, target_database, NULL,
      "database", checksum_type);
}

gboolean checksum_database(gchar *target_database, struct database_level_checksum *database_checksum, MYSQL *conn)
{
  gboolean checksum_ok = TRUE;
  if (!database_checksum->skip_schema && database_checksum->schema)
    checksum_ok &= checksum_database_template(target_database, database_checksum->schema, conn,
        "Schema create checksum", "database_schema", checksum_database_defaults);
  if (!database_checksum->skip_routine && database_checksum->routine)
    checksum_ok &= checksum_database_template(target_database, database_checksum->routine, conn,
        "Routines checksum", "database_routines", checksum_process_structure);
  if (!database_checksum->skip_event && database_checksum->event)
    checksum_ok &= checksum_database_template(target_database, database_checksum->event, conn,
        "Events checksum", "database_events", checksum_events_structure_from_database);
  if (!database_checksum->skip_trigger && database_checksum->trigger)
    checksum_ok &= checksum_database_template(target_database, database_checksum->trigger, conn,
        "Triggers checksum", "database_triggers", checksum_trigger_structure_from_database);
  return checksum_ok;
}

static gboolean checksum_dbt_template(gchar *target_database, gchar *source_table_name, gchar *dbt_checksum, MYSQL *conn, const gchar *message, const gchar *checksum_type, gchar *fun(MYSQL *, gchar *, gchar *))
{
  trace("checksum_dbt_template:: %s %s", target_database, source_table_name);
  const char *checksum = fun(conn, target_database, source_table_name);
  trace("checksum_dbt_template:: function executed: %s %s", target_database, source_table_name);
  return checksum_template(dbt_checksum, checksum,
      "%s mismatch found for %s.%s: got %s, expecting %s",
      "%s confirmed for %s.%s", message, target_database, source_table_name,
      "table", checksum_type);
}

gboolean checksum_dbt(gchar *target_database, gchar *source_table_name, gboolean is_view, struct table_level_checksum *table_checksum, MYSQL *conn)
{
  gboolean checksum_ok = TRUE;
  if (checksum_mode != CHECKSUM_SKIP)
  {
    if (!table_checksum->skip_schema && table_checksum->schema)
    {
      if (is_view)
        checksum_ok &= checksum_dbt_template(target_database, source_table_name, table_checksum->schema, conn,
            "View checksum", "view_schema", checksum_view_structure);
      else
        checksum_ok &= checksum_dbt_template(target_database, source_table_name, table_checksum->schema, conn,
            "Structure checksum", "table_schema", checksum_table_structure);
    }
    if (!table_checksum->skip_index && table_checksum->index)
      checksum_ok &= checksum_dbt_template(target_database, source_table_name, table_checksum->index, conn,
          "Schema index checksum", "table_indexes", checksum_table_indexes);

    if (!table_checksum->skip_trigger && table_checksum->trigger)
      checksum_ok &= checksum_dbt_template(target_database, source_table_name, table_checksum->trigger, conn,
          "Trigger checksum", "table_triggers", checksum_trigger_structure);

    if (!table_checksum->skip_data && table_checksum->data)
      checksum_ok &= checksum_dbt_template(target_database, source_table_name, table_checksum->data, conn,
          "Data checksum", "table_data", checksum_table);
  }
  return checksum_ok;
}

void print_checksum_help()
{
  print_bool("checksum-all", dump_checksums);
  print_bool("data-checksums", data_checksums);
  print_bool("schema-checksums", schema_checksums);
  print_bool("no-schema-checksums", !schema_checksums);
  print_bool("routine-checksums", routine_checksums);
  print_bool("skip-database-checksums", skip_database_checksums);
  print_bool("skip-data-checksums", skip_data_checksums);
  print_bool("skip-table-checksums", skip_table_checksums);
  print_bool("skip-index-checksums", skip_index_checksums);
  print_bool("skip-view-checksums", skip_view_checksums);
  print_bool("skip-trigger-checksums", skip_trigger_checksums);
  print_bool("skip-routine-checksums", skip_routine_checksums);
  print_bool("skip-event-checksums", skip_event_checksums);
}
