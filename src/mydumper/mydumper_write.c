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
#include <glib/gstdio.h>
#include <math.h>
#include <mysqld_error.h>

#include "mydumper/mydumper_write.h"

#include "mydumper/mydumper.h"
#include "mydumper/mydumper_arguments.h"
#include "mydumper/mydumper_common.h"
#include "mydumper/mydumper_database.h"
#include "mydumper/mydumper_escape.h"
#include "mydumper/mydumper_file_handler.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_jobs.h"
#include "mydumper/mydumper_masquerade.h"
#include "mydumper/mydumper_start_dump.h"
#include "mydumper/mydumper_working_thread.h"

/* Some earlier versions of MySQL do not yet define MYSQL_TYPE_JSON */
#ifndef MYSQL_TYPE_JSON
#define MYSQL_TYPE_JSON 245
#endif

/* Program options */
gchar *where_option = NULL;

const gchar *insert_statement = INSERT;
guint        statement_size = STATEMENT_BUFFER_INITIAL_SIZE;
guint64      max_statement_size = 0;
GMutex      *max_statement_size_mutex = NULL;
guint        complete_insert = 0;
gboolean     system_versioning_history = FALSE;
guint        chunk_filesize = 0;
gboolean     load_data = FALSE;
gboolean     csv = FALSE;
gboolean     clickhouse = FALSE;
gboolean     include_header = FALSE;
const gchar *fields_enclosed_by = NULL;
gchar       *fields_escaped_by = NULL;
gchar       *fields_terminated_by = NULL;
gchar       *lines_starting_by = NULL;
gchar       *lines_terminated_by = NULL;
gchar       *statement_terminated_by = NULL;
gchar       *row_delimiter = NULL;
const gchar *fields_enclosed_by_ld = NULL;
gchar       *lines_starting_by_ld = NULL;
gchar       *lines_terminated_by_ld = NULL;
gchar       *statement_terminated_by_ld = NULL;
gchar       *fields_terminated_by_ld = NULL;
gboolean     insert_ignore = FALSE;
gboolean     replace = FALSE;
gboolean     hex_blob = FALSE;
gboolean     skip_column_type_check = FALSE;

static gboolean binary_introducer = FALSE;  // see needs_binary_introducer()

static void emit_dump_write_event(GLogLevelFlags level, const gchar *message, const gchar *status, struct table_job *tj, const gchar *filename, gint saved_errno)
{
  gchar *thread_id = NULL;
  gchar *errno_text = NULL;

  if (!machine_log_json_enabled())
  {
    return;
  }

  thread_id = tj != NULL ? g_strdup_printf("%u", tj->td->thread_id) : NULL;
  errno_text = saved_errno > 0 ? g_strdup_printf("%d", saved_errno) : NULL;
  machine_log_event(G_LOG_DOMAIN, level,
      "MESSAGE", message,
      "EVENT", "dump_data_file",
      "PHASE", "dump_data",
      "STATUS", status,
      "THREAD_ID", thread_id != NULL ? thread_id : "",
      "DB", tj != NULL ? tj->dbt->database->source_database : "",
      "TABLE", tj != NULL ? tj->dbt->table : "",
      "FILENAME", filename != NULL ? filename : "",
      "ERROR_CODE", errno_text != NULL ? errno_text : "",
      "RETRYABLE", "false",
      "FATAL", (level & (G_LOG_LEVEL_ERROR | G_LOG_LEVEL_CRITICAL)) != 0U ? "true" : "false",
      NULL);
  g_free(thread_id);
  g_free(errno_text);
}

static gboolean update_files_on_table_job(struct table_job *tj)
{
  if (tj->rows->file < 0)
  {
    g_assert(tj->rows->filename == NULL);
    tj->rows->filename = build_rows_filename(tj->dbt->database->database_name_in_filename, tj->dbt->table_filename, tj->part, tj->sub_part);
    tj->rows->file = m_open(&(tj->rows->filename), "w");
    trace("Thread %d: Filename assigned(%d): %s", tj->td->thread_id, tj->rows->file, tj->rows->filename);

    if (tj->sql)
    {
      g_assert(tj->sql->filename == NULL);
      tj->sql->filename = build_sql_filename(tj->dbt->database->database_name_in_filename, tj->dbt->table_filename, tj->part, tj->sub_part);
      tj->sql->file = m_open(&(tj->sql->filename), "w");
      trace("Thread %d: Filename assigned: %s", tj->td->thread_id, tj->sql->filename);
      return TRUE;
    }
  }
  return FALSE;
}

static void message_dumping_data_short(struct table_job *tj)
{
  // Use cached count for O(1) access instead of O(n) g_list_length()
  g_mutex_lock(transactional_table->mutex);
  guint transactional_table_size = transactional_table->count;
  g_mutex_unlock(transactional_table->mutex);
  g_mutex_lock(non_transactional_table->mutex);
  guint non_transactional_table_size = non_transactional_table->count;
  g_mutex_unlock(non_transactional_table->mutex);
  if (machine_log_json)
  {
    gchar *thread_id = g_strdup_printf("%u", tj->td->thread_id);
    gchar *progress_pct = g_strdup_printf("%" G_GINT64_FORMAT,
        tj->dbt->rows_total != 0 ? 100 * tj->dbt->rows / tj->dbt->rows_total : 0);
    gchar *tables_remaining = g_strdup_printf("%u", non_transactional_table_size + transactional_table_size);
    gchar *tables_total = g_strdup_printf("%u", g_hash_table_size(all_dbts));
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "dump table progress",
        "EVENT", "dump_table_progress",
        "PHASE", "dump_data",
        "STATUS", "progress",
        "THREAD_ID", thread_id,
        "DB", masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database,
        "TABLE", masquerade_filename ? tj->dbt->table_filename : tj->dbt->table,
        "PROGRESS_PCT", progress_pct,
        "TABLES_REMAINING", tables_remaining,
        "TABLES_TOTAL", tables_total,
        NULL);
    g_free(thread_id);
    g_free(progress_pct);
    g_free(tables_remaining);
    g_free(tables_total);
    return;
  }
  g_message("Thread %d: %s%s%s.%s%s%s [ %" G_GINT64_FORMAT "%% ] | Tables: %u/%u",
      tj->td->thread_id,
      identifier_quote_character_str, masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database, identifier_quote_character_str,
      identifier_quote_character_str, masquerade_filename ? tj->dbt->table_filename : tj->dbt->table, identifier_quote_character_str,
      tj->dbt->rows_total != 0 ? 100 * tj->dbt->rows / tj->dbt->rows_total : 0, non_transactional_table_size + transactional_table_size, g_hash_table_size(all_dbts));
}

static void message_dumping_data_long(struct table_job *tj)
{
  // Use cached count for O(1) access instead of O(n) g_list_length()
  g_mutex_lock(transactional_table->mutex);
  guint transactional_table_size = transactional_table->count;
  g_mutex_unlock(transactional_table->mutex);
  g_mutex_lock(non_transactional_table->mutex);
  guint non_transactional_table_size = non_transactional_table->count;
  g_mutex_unlock(non_transactional_table->mutex);
  if (machine_log_json)
  {
    gchar *thread_id = g_strdup_printf("%u", tj->td->thread_id);
    gchar *progress_pct = g_strdup_printf("%" G_GINT64_FORMAT,
        tj->dbt->rows_total != 0 ? 100 * tj->dbt->rows / tj->dbt->rows_total : 0);
    gchar *rows_done = g_strdup_printf("%" G_GUINT64_FORMAT, tj->dbt->rows);
    gchar *rows_total = g_strdup_printf("%" G_GUINT64_FORMAT,
        tj->dbt->rows_total < tj->dbt->rows ? tj->dbt->rows : tj->dbt->rows_total);
    gchar *tables_remaining = g_strdup_printf("%u", non_transactional_table_size + transactional_table_size);
    gchar *tables_total = g_strdup_printf("%u", g_hash_table_size(all_dbts));
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "dump table progress",
        "EVENT", "dump_table_progress",
        "PHASE", "dump_data",
        "STATUS", "progress",
        "THREAD_ID", thread_id,
        "DB", masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database,
        "TABLE", masquerade_filename ? tj->dbt->table_filename : tj->dbt->table,
        "FILENAME", tj->rows->filename,
        "PROGRESS_PCT", progress_pct,
        "ROWS_DONE", rows_done,
        "ROWS_TOTAL", rows_total,
        "TABLES_REMAINING", tables_remaining,
        "TABLES_TOTAL", tables_total,
        NULL);
    g_free(thread_id);
    g_free(progress_pct);
    g_free(rows_done);
    g_free(rows_total);
    g_free(tables_remaining);
    g_free(tables_total);
    return;
  }
  g_message("Thread %d: dumping data from %s%s%s.%s%s%s%s%s%s%s%s%s%s%s%s%s into %s | Completed: %" G_GINT64_FORMAT "%% (%" G_GUINT64_FORMAT "/%" G_GUINT64_FORMAT ") | Remaining tables: %u / %u",
      tj->td->thread_id,
      identifier_quote_character_str, masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database, identifier_quote_character_str,
      identifier_quote_character_str, masquerade_filename ? tj->dbt->table_filename : tj->dbt->table, identifier_quote_character_str,
      tj->partition ? " " : "", tj->partition ? tj->partition : "",
      (tj->where->len || where_option || tj->dbt->where) ? " WHERE " : "", tj->where->len ? tj->where->str : "",
      (tj->where->len && where_option) ? " AND " : "", where_option ? where_option : "",
      ((tj->where->len || where_option) && tj->dbt->where) ? " AND " : "", tj->dbt->where ? tj->dbt->where : "",
      order_by_primary_key && tj->dbt->primary_key_separated_by_comma ? " ORDER BY " : "", order_by_primary_key && tj->dbt->primary_key_separated_by_comma ? tj->dbt->primary_key_separated_by_comma : "",
      tj->rows->filename,
      tj->dbt->rows_total != 0 ? 100 * tj->dbt->rows / tj->dbt->rows_total : 0, tj->dbt->rows, tj->dbt->rows_total < tj->dbt->rows ? tj->dbt->rows : tj->dbt->rows_total,
      non_transactional_table_size + transactional_table_size, g_hash_table_size(all_dbts));
}

void (*message_dumping_data)(struct table_job *tj);

void initialize_write()
{
  if (verbose > 3)
    message_dumping_data = &message_dumping_data_long;
  else
    message_dumping_data = &message_dumping_data_short;

  // rows chunks have precedence over chunk_filesize
  if (starting_chunk_step_size > 0 && chunk_filesize > 0)
  {
    //    chunk_filesize = 0;
    //    g_warning("--chunk-filesize disabled by --rows option");
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_WARNING,
          "MESSAGE", "chunking by rows and filesize",
          "EVENT", "dump_config",
          "PHASE", "startup",
          "STATUS", "warning",
          "FATAL", "false",
          NULL);
    }
    g_warning("We are going to chunk by row and by filesize when possible");
  }

  g_assert(fields_enclosed_by);  // initialized in detect_quote_character()

  binary_introducer = g_ascii_strcasecmp(set_names_in_file_by_default, BINARY_CHARSET) != 0;
  if (output_format == CLICKHOUSE && hex_blob)
    g_warning("--hex-blob is ignored with --format=CLICKHOUSE: ClickHouse reads binary values only as quoted strings");

  if (fields_enclosed_by_ld && strlen(fields_enclosed_by_ld) > 1)
    m_critical("--fields-enclosed-by must be a single character");
  if (fields_escaped_by && strlen(fields_escaped_by) > 1)
    m_critical("--fields-escaped-by must be a single character");

  max_statement_size_mutex = g_mutex_new();

  switch (output_format)
  {
    case CLICKHOUSE:
    case SQL_INSERT:
      if (fields_enclosed_by_ld)
        fields_enclosed_by = fields_enclosed_by_ld;

      if (fields_terminated_by_ld == NULL)
        fields_terminated_by = g_strdup(",");
      else if (g_strcmp0(fields_terminated_by_ld, "\\t") == 0)
        fields_terminated_by = g_strdup("\t");
      else
        fields_terminated_by = replace_escaped_strings(g_strdup(fields_terminated_by_ld));

      if (!lines_starting_by_ld)
        lines_starting_by = g_strdup("(");
      else
        lines_starting_by = replace_escaped_strings(g_strdup(lines_starting_by_ld));

      if (!lines_terminated_by_ld)
        lines_terminated_by = g_strdup(")\n");
      else
        lines_terminated_by = replace_escaped_strings(g_strdup(lines_terminated_by_ld));

      if (!statement_terminated_by_ld)
        statement_terminated_by = g_strdup(";\n");
      else
        statement_terminated_by = replace_escaped_strings(g_strdup(statement_terminated_by_ld));

      row_delimiter = g_strdup(",");
      break;
    case LOAD_DATA:
      if (!fields_enclosed_by_ld)
      {
        fields_enclosed_by = "";
        fields_enclosed_by_ld = fields_enclosed_by;
      }
      else
        fields_enclosed_by = fields_enclosed_by_ld;

      if (fields_escaped_by)
      {
        if (strcmp(fields_escaped_by, "\\") == 0)
          fields_escaped_by = g_strdup("\\\\");
      }
      else
        fields_escaped_by = g_strdup("\\\\");

      if (fields_terminated_by_ld == NULL)
      {
        fields_terminated_by = g_strdup("\t");
        fields_terminated_by_ld = g_strdup("\\t");
      }
      else if (g_strcmp0(fields_terminated_by_ld, "\\t") == 0)
      {
        fields_terminated_by = g_strdup("\t");
        fields_terminated_by_ld = g_strdup("\\t");
      }
      else
        fields_terminated_by = replace_escaped_strings(g_strdup(fields_terminated_by_ld));

      if (!lines_starting_by_ld)
      {
        lines_starting_by = g_strdup("");
        lines_starting_by_ld = lines_starting_by;
      }
      else
        lines_starting_by = replace_escaped_strings(g_strdup(lines_starting_by_ld));

      if (!lines_terminated_by_ld)
      {
        lines_terminated_by = g_strdup("\n");
        lines_terminated_by_ld = g_strdup("\\n");
      }
      else
        lines_terminated_by = replace_escaped_strings(g_strdup(lines_terminated_by_ld));

      if (!statement_terminated_by_ld)
      {
        statement_terminated_by = g_strdup("");
        statement_terminated_by_ld = statement_terminated_by;
      }
      else
        statement_terminated_by = replace_escaped_strings(g_strdup(statement_terminated_by_ld));

      row_delimiter = g_strdup("");
      break;
    case CSV:
      if (!fields_enclosed_by_ld)
      {
        fields_enclosed_by = "\"";
        fields_enclosed_by_ld = fields_enclosed_by;
      }
      else
        fields_enclosed_by = fields_enclosed_by_ld;

      if (fields_escaped_by)
      {
        if (strcmp(fields_escaped_by, "\\") == 0)
          fields_escaped_by = g_strdup("\\\\");
      }
      else
        fields_escaped_by = g_strdup("\\\\");

      if (fields_terminated_by_ld == NULL)
      {
        fields_terminated_by = g_strdup(",");
        fields_terminated_by_ld = fields_terminated_by;
      }
      else if (g_strcmp0(fields_terminated_by_ld, "\\t") == 0)
      {
        fields_terminated_by = g_strdup("\t");
        fields_terminated_by_ld = g_strdup("\\t");
      }
      else
        fields_terminated_by = replace_escaped_strings(g_strdup(fields_terminated_by_ld));

      if (!lines_starting_by_ld)
      {
        lines_starting_by = g_strdup("");
        lines_starting_by_ld = lines_starting_by;
      }
      else
        lines_starting_by = replace_escaped_strings(g_strdup(lines_starting_by_ld));

      if (!lines_terminated_by_ld)
      {
        lines_terminated_by = g_strdup("\n");
        lines_terminated_by_ld = g_strdup("\\n");
      }
      else
        lines_terminated_by = replace_escaped_strings(g_strdup(lines_terminated_by_ld));

      if (!statement_terminated_by_ld)
      {
        statement_terminated_by = g_strdup("");
        statement_terminated_by_ld = statement_terminated_by;
      }
      else
        statement_terminated_by = replace_escaped_strings(g_strdup(statement_terminated_by_ld));
      row_delimiter = g_strdup("");
      break;
  }

  if (insert_ignore && replace)
  {
    m_error("You can't use --insert-ignore and --replace at the same time");
  }

  if (insert_ignore)
    insert_statement = INSERT_IGNORE;

  if (replace)
    insert_statement = REPLACE;
}

void finalize_write()
{
  g_free(fields_terminated_by);
  g_free(lines_starting_by);
  g_free(lines_terminated_by);
  g_free(statement_terminated_by);
}

/* BINARY, VARBINARY and BLOB columns. MYSQL_TYPE_BLOB is shared by BLOB and
 * TEXT: only binary (charsetnr 63) columns qualify */
static gboolean is_binary_string(const MYSQL_FIELD *field)
{
  return field->charsetnr == 63 && (field->type == MYSQL_TYPE_BLOB || field->type == MYSQL_TYPE_VAR_STRING || field->type == MYSQL_TYPE_STRING);
}

gboolean is_hex_blob(MYSQL_FIELD field)
{
  return hex_blob && is_binary_string(&field);
}

/*
 * The _binary introducer keeps the bytes of a binary value as they are when
 * the data files use a SET NAMES other than binary: without it MySQL reads
 * them in that character set and warns (1300 Invalid utf8mb4 character
 * string). Under SET NAMES binary, the default, every string literal is
 * already binary and the introducer is left out.
 * BINARY_FLAG is not used: it is also set on temporal types, on columns with
 * a _bin collation and on MariaDB JSON, UUID, INET4 and INET6, where _binary
 * changes the value (#2291, #2405) or is rejected (JSON, ERROR 3144).
 * binary_introducer is set in initialize_write().
 */
static gboolean needs_binary_introducer(const MYSQL_FIELD *field)
{
  return binary_introducer &&
         (is_binary_string(field) || field->type == MYSQL_TYPE_GEOMETRY || field->type == MYSQL_TYPE_BIT);
}

/*
 * TRUE when the values of the field can be written without quotes in an
 * INSERT statement. It is decided by the column type that the server sends in
 * the result set metadata, and every type not listed is quoted. NUM_FLAG is
 * not used: the client library computes it, and some libraries set it on
 * string columns (issue #2413). The list matches IS_NUM() of the MySQL client
 * headers, so the output does not change with libraries that set NUM_FLAG
 * correctly. Keep it in sync with NUMERIC_DATA_TYPES in mydumper_table.c.
 */
#if defined(MARIADB_PACKAGE_VERSION)
#define BUILD_CLIENT_VERSION MARIADB_PACKAGE_VERSION
#elif defined(LIBMYSQL_VERSION)
#define BUILD_CLIENT_VERSION LIBMYSQL_VERSION
#else
#define BUILD_CLIENT_VERSION "unknown"
#endif

static gboolean field_is_unquoted_numeric(const MYSQL_FIELD *field)
{
  switch (field->type)
  {
    case MYSQL_TYPE_TINY:
    case MYSQL_TYPE_SHORT:
    case MYSQL_TYPE_INT24:
    case MYSQL_TYPE_LONG:
    case MYSQL_TYPE_LONGLONG:
    case MYSQL_TYPE_DECIMAL:
    case MYSQL_TYPE_NEWDECIMAL:
    case MYSQL_TYPE_FLOAT:
    case MYSQL_TYPE_DOUBLE:
    case MYSQL_TYPE_YEAR:
      return TRUE;
    default:
      return FALSE;
  }
}

/*
 * Declared type (lower-case DATA_TYPE) of the column that the field reads,
 * or NULL when the column is numeric or unknown. Expressions have no original
 * column name and are never looked up. A field of the table itself is looked
 * up by its original column name, so a column selected under another name
 * keeps its type. A field of a view is looked up by its name, as its original
 * table and column are the ones of the base table.
 */
static const gchar *declared_column_type(const struct db_table *dbt, const MYSQL_FIELD *field)
{
  if (!dbt->column_types || !field->org_name || !*field->org_name || !field->name)
    return NULL;
  const gchar *name = field->name;
  if (field->org_table && *field->org_table)
  {
    gchar *org_table = identifier_quote_character_protect(field->org_table);
    if (g_strcmp0(org_table, dbt->table) == 0)
      name = field->org_name;
    g_free(org_table);
  }
  gchar       *column = g_utf8_strdown(name, -1);
  const gchar *type = g_hash_table_lookup(dbt->column_types, column);
  g_free(column);
  return type;
}

/*
 * Before the first rows of a table are written, checks that no column
 * declared with a non numeric type (information_schema.COLUMNS.DATA_TYPE) is
 * reported by the client library with a numeric type. That happens when the
 * library does not match the headers mydumper was built with, and its values
 * would be written unquoted and restored wrong or not at all. The dump stops,
 * as no metadata of that library can be trusted.
 *
 * Only real columns are checked: an expression (columns_on_select or a
 * replaced column) has no original column name.
 */
static void verify_column_types(struct db_table *dbt, MYSQL_FIELD *fields, guint num_fields)
{
  // --skip-column-type-check: servers whose DATA_TYPE are not the ones of
  // MySQL, like the UInt32 or Nullable(Int64) of ClickHouse
  if (skip_column_type_check || !dbt->column_types || !g_atomic_int_compare_and_exchange(&dbt->column_types_verified, 0, 1))
    return;
  for (guint i = 0; i < num_fields; i++)
  {
    if (!field_is_unquoted_numeric(&fields[i]))
      continue;
    const gchar *declared = declared_column_type(dbt, &fields[i]);
    if (declared)
      m_critical(
          "Column `%s`.`%s`.`%s` is declared %s, but the client library reports it with the numeric type %d (flags %u). "
          "Its values would be written without quotes and could not be restored, so the dump stops. Check the client "
          "library: loaded %s, mydumper was built with %s.",
          dbt->database->source_database, dbt->table, fields[i].name, declared, (int)fields[i].type, fields[i].flags,
          mysql_get_client_info(), BUILD_CLIENT_VERSION);
  }
}

/*
 * MariaDB UUID, INET4 and INET6 values are sent as text, but the client
 * library can report the column as binary (BINARY_FLAG, charset 63). Written
 * as _binary or hex, MariaDB reads them as the 16 (or 4) byte form and stores
 * a nil or wrong value (issues #2291 and #2405). They are written as text.
 */
static gboolean is_native_text_type(const gchar *type, gsize length)
{
  if (!type)
    return FALSE;
  return (length == 4 && g_ascii_strncasecmp(type, "uuid", 4) == 0) ||
         (length == 5 && (g_ascii_strncasecmp(type, "inet4", 5) == 0 || g_ascii_strncasecmp(type, "inet6", 5) == 0));
}

/*
 * The declared type is used with every client library. When it is not known,
 * MariaDB Connector/C can still give the type name of the result column.
 */
static gboolean is_native_text_field(const struct db_table *dbt, const MYSQL_FIELD *field)
{
  const gchar *declared = declared_column_type(dbt, field);
  if (declared)
    return is_native_text_type(declared, strlen(declared));
#ifdef MARIADB_FIELD_ATTR_LAST
  MARIADB_CONST_STRING type_name = {0};
  if (mariadb_field_attr(&type_name, field, MARIADB_FIELD_ATTR_DATA_TYPE_NAME) == 0)
    return is_native_text_type(type_name.str, type_name.length);
#endif
  return FALSE;
}

static void append_quoted_identifier(GString *statement, const char *name)
{
  char *protected_name = identifier_quote_character_protect((char *)name);
  g_string_append(statement, identifier_quote_character_str);
  g_string_append(statement, protected_name);
  g_string_append(statement, identifier_quote_character_str);
  g_free(protected_name);
}

static GList *get_anonymized_functions_of_column(const struct db_table *dbt, const MYSQL_FIELD *field)
{
  return dbt->anonymized_function ? g_hash_table_lookup(dbt->anonymized_function, field->name) : NULL;
}

/*
 * apply and constant are SQL expressions. An INSERT has them in place of the
 * value, but LOAD DATA reads the data file as text, so there they go in the SET
 * clause of the statement. Returns the expression of the column, which replaces
 * value (freed), or value when the column has none of these functions.
 */
static gchar *apply_sql_functions_to_load_data_value(GList *functions, gchar *value, guint column)
{
  for (; functions; functions = functions->next)
  {
    struct function_pointer *f = functions->data;
    if (!f->is_pre)
      continue;
    gchar *expression;
    if (f->function == &constant_function)
      expression = g_strdup(f->parse->data);
    else
    {
      gchar *argument = value ? g_strdup(value) : g_strdup_printf("@mydumper_col_%u", column);
      expression = g_strconcat(f->parse->data, argument, f->parse->next ? f->parse->next->data : NULL, NULL);
      g_free(argument);
    }
    g_free(value);
    value = expression;
  }
  return value;
}

/*
 * Appends the column list of the LOAD DATA statement, with the SET clause when
 * a column needs a conversion or has a masquerade function that is a SQL
 * expression: "(col,@mydumper_col_1)SET `x`=UNHEX(@mydumper_col_1)".
 *
 * The values are read into user variables named after the position of the
 * column, so they cannot collide with each other whatever the column names are.
 *
 * With columns_on_insert, its columns replace the ones of the result, as they
 * are written; the conversions are only applied when there are as many of
 * them as columns in the result.
 */
static void append_load_data_columns(GString *statement, MYSQL_FIELD *fields, guint num_fields, struct db_table *dbt)
{
  gchar **target_columns = NULL;
  if (dbt->columns_on_insert)
  {
    target_columns = g_strsplit(dbt->columns_on_insert, ",", 0);
    if (g_strv_length(target_columns) != num_fields)
    {
      g_warning("%s.%s: columns_on_insert has %u columns and the result %u: the values are loaded into them without conversion", dbt->database->source_database, dbt->table, g_strv_length(target_columns), num_fields);
      g_strfreev(target_columns);
      g_string_append_printf(statement, "(%s)", dbt->columns_on_insert);
      return;
    }
  }

  GString *set = g_string_new(NULL);
  g_string_append_c(statement, '(');
  for (guint i = 0; i < num_fields; ++i)
  {
    if (i > 0)
      g_string_append_c(statement, ',');
    const gchar *function = NULL;
    if (get_product() == SERVER_TYPE_MARIADB && is_native_text_field(dbt, &fields[i]))
      // Read as text, whatever the CHARACTER SET of the LOAD DATA is
      function = "CONVERT(@mydumper_col_%u USING UTF8MB4)";
    else if (fields[i].type == MYSQL_TYPE_JSON)
      function = "CONVERT(@mydumper_col_%u USING UTF8MB4)";
    else if (is_hex_blob(fields[i]))
      function = "UNHEX(@mydumper_col_%u)";

    gchar *value = function ? g_strdup_printf(function, i) : NULL;
    value = apply_sql_functions_to_load_data_value(get_anonymized_functions_of_column(dbt, &fields[i]), value, i);

    // The column name goes in the column list, or in the SET clause
    GString *target = statement;
    if (value)
    {
      g_string_append_printf(statement, "@mydumper_col_%u", i);
      g_string_append(set, set->len ? "," : "SET ");
      target = set;
    }

    if (target_columns)
      g_string_append(target, g_strstrip(target_columns[i]));
    else
      append_quoted_identifier(target, fields[i].name);

    if (value)
    {
      g_string_append_c(set, '=');
      g_string_append(set, value);
      g_free(value);
    }
  }
  g_string_append_c(statement, ')');
  g_string_append(statement, set->str);
  g_string_free(set, TRUE);
  g_strfreev(target_columns);
}

void append_columns(GString *statement, MYSQL_FIELD *fields, guint num_fields)
{
  guint i = 0;
  for (i = 0; i < num_fields; ++i)
  {
    if (i > 0)
    {
      g_string_append_c(statement, ',');
    }
    append_quoted_identifier(statement, fields[i].name);
  }
}

// Reports, once per table and before any of its rows is written, the masquerade
// functions of columns that are not in the result. The other workers wait for
// it, as it stops the dump with --strict-config
static void verify_anonymized_function(struct db_table *dbt, MYSQL_FIELD *fields, guint num_fields)
{
  if (!dbt->anonymized_function || g_atomic_int_get(&dbt->anonymized_function_verified))
    return;
  g_mutex_lock(dbt->write_mutex);
  if (!dbt->anonymized_function_verified)
  {
    gchar        *section = build_config_file_dbt_key(dbt->database->source_database, dbt->table);
    const gchar **columns = g_new0(const gchar *, num_fields + 1);
    for (guint i = 0; i < num_fields; i++)
      columns[i] = fields[i].name;
    report_unknown_config_columns(section, "Masquerade", dbt->anonymized_function, columns);
    g_free(columns);
    g_free(section);
    g_atomic_int_set(&dbt->anonymized_function_verified, 1);
  }
  g_mutex_unlock(dbt->write_mutex);
}

void build_insert_statement(struct db_table *dbt, MYSQL_FIELD *fields, guint num_fields)
{
  GString *i_s = g_string_new(insert_statement);
  g_string_append(i_s, " INTO ");
  g_string_append_c(i_s, identifier_quote_character);
  g_string_append(i_s, dbt->table);
  g_string_append_c(i_s, identifier_quote_character);
  if (dbt->columns_on_insert)
  {
    g_string_append(i_s, " (");
    g_string_append(i_s, dbt->columns_on_insert);
    g_string_append(i_s, ")");
  }
  else
  {
    if (dbt->complete_insert)
    {
      g_string_append(i_s, " (");
      append_columns(i_s, fields, num_fields);
      g_string_append(i_s, ")");
    }
  }
  g_string_append(i_s, " VALUES");
  dbt->insert_statement = i_s;
}

gboolean real_write_data(int file, float *filesize, GString *data)
{
  size_t   written = 0;
  ssize_t  r = 0;
  gboolean second_write_zero = FALSE;
  while (written < data->len)
  {
    r = write(file, data->str + written, data->len - written);
    if (r < 0)
    {
      g_critical("Couldn't write data to a file(%d): %s", file, strerror(errno));
      errors++;
      return FALSE;
    }
    if (r == 0)
    {
      if (second_write_zero)
      {
        g_critical("Couldn't write data to a file: %s", strerror(errno));
        errors++;
        return FALSE;
      }
      second_write_zero = TRUE;
    }
    else
    {
      second_write_zero = FALSE;
    }
    written += r;
  }
  *filesize += written;
  dump_summary_add_bytes((guint64)written);
  return TRUE;
}

gboolean write_data(int file, GString *data)
{
  float f = 0;
  return real_write_data(file, &f, data);
}

void initialize_load_data_statement_suffix(struct db_table *dbt, MYSQL_FIELD *fields, guint num_fields)
{
  //  gchar *character_set=set_names_in_conn_by_default != NULL ? set_names_in_conn_by_default : dbt->character_set /* "BINARY"*/;
  GString *load_data_suffix = g_string_sized_new(statement_size);
  g_string_append_printf(load_data_suffix, "%s' INTO TABLE %s%s%s ", exec_per_thread_extension, identifier_quote_character_str, dbt->table, identifier_quote_character_str);
  g_string_append_printf(load_data_suffix, "CHARACTER SET %s ", load_data_character_set);
  if (fields_terminated_by_ld)
    g_string_append_printf(load_data_suffix, "FIELDS TERMINATED BY '%s' ", fields_terminated_by_ld);
  if (fields_enclosed_by_ld)
    g_string_append_printf(load_data_suffix, "ENCLOSED BY '%s' ", fields_enclosed_by_ld);
  if (fields_escaped_by)
    g_string_append_printf(load_data_suffix, "ESCAPED BY '%s' ", fields_escaped_by);
  g_string_append(load_data_suffix, "LINES ");
  if (lines_starting_by_ld)
    g_string_append_printf(load_data_suffix, "STARTING BY '%s' ", lines_starting_by_ld);
  g_string_append_printf(load_data_suffix, "TERMINATED BY '%s' ", lines_terminated_by_ld);
  if (include_header)
    g_string_append(load_data_suffix, "IGNORE 1 LINES ");
  append_load_data_columns(load_data_suffix, fields, num_fields, dbt);
  g_string_append(load_data_suffix, ";\n");
  dbt->load_data_suffix = load_data_suffix;
}

void initialize_clickhouse_statement_suffix(struct db_table *dbt, MYSQL_FIELD *fields, guint num_fields)
{
  gchar *character_set = set_names_in_conn_by_default != NULL ? set_names_in_conn_by_default : dbt->character_set /* "BINARY"*/;
  dbt->load_data_suffix = g_string_sized_new(statement_size);
  g_string_append_printf(dbt->load_data_suffix, "%s' INTO TABLE %s%s%s ", exec_per_thread_extension, identifier_quote_character_str, dbt->table, identifier_quote_character_str);
  if (character_set && strlen(character_set) != 0)
    g_string_append_printf(dbt->load_data_suffix, "CHARACTER SET %s ", character_set);
  if (fields_terminated_by_ld)
    g_string_append_printf(dbt->load_data_suffix, "FIELDS TERMINATED BY '%s' ", fields_terminated_by_ld);
  if (fields_enclosed_by_ld)
    g_string_append_printf(dbt->load_data_suffix, "ENCLOSED BY '%s' ", fields_enclosed_by_ld);
  if (fields_escaped_by)
    g_string_append_printf(dbt->load_data_suffix, "ESCAPED BY '%s' ", fields_escaped_by);
  g_string_append(dbt->load_data_suffix, "LINES ");
  if (lines_starting_by_ld)
    g_string_append_printf(dbt->load_data_suffix, "STARTING BY '%s' ", lines_starting_by_ld);
  g_string_append_printf(dbt->load_data_suffix, "TERMINATED BY '%s' ", lines_terminated_by_ld);
  if (include_header)
    g_string_append(dbt->load_data_suffix, "IGNORE 1 LINES ");
  append_load_data_columns(dbt->load_data_suffix, fields, num_fields, dbt);
  g_string_append(dbt->load_data_suffix, ";\n");
}

void initialize_load_data_header(struct db_table *dbt, MYSQL_FIELD *fields, guint num_fields)
{
  dbt->load_data_header = g_string_sized_new(statement_size);
  guint i = 0;
  for (i = 0; i < num_fields - 1; ++i)
  {
    g_string_append(dbt->load_data_header, fields_enclosed_by);
    g_string_append(dbt->load_data_header, fields[i].name);
    g_string_append(dbt->load_data_header, fields_enclosed_by);
    g_string_append(dbt->load_data_header, fields_terminated_by);
  }
  g_string_append(dbt->load_data_header, fields_enclosed_by);
  g_string_append(dbt->load_data_header, fields[i].name);
  g_string_append(dbt->load_data_header, fields_enclosed_by);
  g_string_append(dbt->load_data_header, lines_terminated_by);
}

static gboolean write_statement(int load_data_file, float *filessize, GString *statement, struct db_table *dbt)
{
  if (!real_write_data(load_data_file, filessize, statement))
  {
    g_critical("Could not write out data for %s.%s", dbt->database->source_database, dbt->table);
    return FALSE;
  }
  // Perf: lock-free running maximum; this runs on every statement flush in
  // every dump thread, and a global mutex here serializes them for the sake
  // of a metadata statistic
  guint64 seen = __atomic_load_n(&max_statement_size, __ATOMIC_RELAXED);
  while (statement->len > seen &&
         !__atomic_compare_exchange_n(&max_statement_size, &seen, statement->len, FALSE, __ATOMIC_RELAXED, __ATOMIC_RELAXED))
    ;
  g_string_set_size(statement, 0);
  return TRUE;
}

void initialize_config_on_string(GString *output)
{
  g_mutex_lock(max_statement_size_mutex);
  g_string_append_printf(output, "[config]\nmax-statement-size = %" G_GUINT64_FORMAT "\n", max_statement_size);
  g_mutex_unlock(max_statement_size_mutex);
  g_string_append_printf(output, "num-sequences = %d\n", num_sequences);
}

void write_load_data_statement(struct table_job *tj)
{
  GString *statement = g_string_sized_new(statement_size);
  char    *basename = g_path_get_basename(tj->rows->filename);
  initialize_sql_statement(statement);
  g_string_append_printf(statement, "%s%s%s", LOAD_DATA_PREFIX, basename, tj->dbt->load_data_suffix->str);
  if (!write_data(tj->sql->file, statement))
  {
    emit_dump_write_event(G_LOG_LEVEL_CRITICAL, "could not write load data statement",
        "failed", tj, tj->sql->filename, errno);
    g_critical("Could not write out data for %s.%s", tj->dbt->database->source_database, tj->dbt->table);
  }
}

void write_clickhouse_statement(struct table_job *tj)
{
  GString *statement = g_string_sized_new(statement_size);
  char    *basename = g_path_get_basename(tj->rows->filename);
  // No SQL header: ClickHouse rejects a standalone /*!...*/ line as an empty query
  g_string_append_printf(statement, "%s INTO %s%s%s FROM INFILE '%s' FORMAT MySQLDump;", insert_statement, identifier_quote_character_str, tj->dbt->table, identifier_quote_character_str, basename);  // , tj->dbt->load_data_suffix->str);
  if (!write_data(tj->sql->file, statement))
  {
    emit_dump_write_event(G_LOG_LEVEL_CRITICAL, "could not write clickhouse statement",
        "failed", tj, tj->sql->filename, errno);
    g_critical("Could not write out data for %s.%s", tj->dbt->database->source_database, tj->dbt->table);
  }
}

gboolean write_header(struct table_job *tj)
{
  if (tj->dbt->load_data_header && !write_data(tj->rows->file, tj->dbt->load_data_header))
  {
    emit_dump_write_event(G_LOG_LEVEL_CRITICAL, "could not write data header",
        "failed", tj, tj->rows->filename, errno);
    g_critical("Could not write header for %s.%s", tj->dbt->database->source_database, tj->dbt->table);
    return FALSE;
  }
  return TRUE;
}

static void write_load_data_column_into_string(MYSQL *conn, gchar *column, MYSQL_FIELD field, gulong length, struct thread_data_buffers buffers, gboolean native_text)
{
  if (!column)
  {
    // NULL is the escape character followed by N
    g_string_append_c(buffers.target_column, *fields_escaped_by);
    g_string_append_c(buffers.target_column, 'N');
  }
  else if (!native_text && is_hex_blob(field))
  {
    // Perf: hex-encode directly into the target buffer tail
    gsize used = buffers.target_column->len;
    g_string_set_size(buffers.target_column, used + length * 2 + 1);
    unsigned long hex_len = mysql_hex_string(buffers.target_column->str + used, column, length);
    g_string_set_size(buffers.target_column, used + hex_len);
  }
  else if (field.type != MYSQL_TYPE_LONG && field.type != MYSQL_TYPE_LONGLONG && field.type != MYSQL_TYPE_INT24 && field.type != MYSQL_TYPE_SHORT)
  {
    g_string_append(buffers.target_column, fields_enclosed_by);
    // Perf: escape directly into the target buffer tail, avoiding the
    // intermediate escaped buffer and one full copy of every byte. The
    // escaping can at worst quadruple the input, so reserve for that.
    gsize used = buffers.target_column->len;
    g_string_set_size(buffers.target_column, used + length * 4 + 2);
    gchar      *tail = buffers.target_column->str + used;
    gsize       final_len;
    const char *conn_charset = mysql_character_set_name(conn);
    if (charset_is_single_byte(conn_charset) || (charset_is_utf8(conn_charset) && field.charsetnr != 63))
    {
      // Perf: single fused pass producing the same bytes as the escape call
      // plus the two fixup passes of the fallback branch
      final_len = fused_load_data_escape(column, length, tail, *fields_escaped_by, *fields_terminated_by);
    }
    else if (*fields_escaped_by == '\\')
    {
      unsigned long new_length = mysql_real_escape_string(conn, tail, column, length);
      new_length++;
      m_escape_char_with_char(*fields_terminated_by, *fields_escaped_by, tail, new_length);
      final_len = strlen(tail);
    }
    else
    {
      // Escape into the second half of the reserved space, then rewrite the
      // backslash escapes into the first half: the rewrite writes at most two
      // bytes per source byte, so it never reaches what it still has to read
      gchar        *escaped = tail + length * 2 + 1;
      unsigned long new_length = mysql_real_escape_string(conn, escaped, column, length);
      final_len = load_data_reescape(escaped, new_length, tail, *fields_escaped_by, *fields_terminated_by);
    }
    g_string_set_size(buffers.target_column, used + final_len);
    g_string_append(buffers.target_column, fields_enclosed_by);
  }
  else
    g_string_append(buffers.target_column, column);
}

static void write_sql_column_into_string(MYSQL *conn, gchar *column, MYSQL_FIELD field, gulong length, struct thread_data_buffers buffers, gboolean native_text)
{
  if (!column)
  {
    g_string_append(buffers.target_column, "NULL");
  }
  else if (field_is_unquoted_numeric(&field))
  {
    g_string_append(buffers.target_column, column);
  }
  else if (length == 0)
  {
    g_string_append_c(buffers.target_column, *fields_enclosed_by);
    g_string_append_c(buffers.target_column, *fields_enclosed_by);
  }
  else if (!native_text && is_hex_blob(field))
  {
    g_string_append(buffers.target_column, "0x");
    // Perf: hex-encode directly into the target buffer tail, avoiding the
    // intermediate escaped buffer and one full copy of every byte
    gsize used = buffers.target_column->len;
    g_string_set_size(buffers.target_column, used + length * 2 + 1);
    unsigned long hex_len = mysql_hex_string(buffers.target_column->str + used, column, length);
    g_string_set_size(buffers.target_column, used + hex_len);
  }
  else
  {
    if (field.type == MYSQL_TYPE_JSON)
      g_string_append(buffers.target_column, "CONVERT(");
    else if (native_text)
      g_string_append(buffers.target_column, "_utf8mb4");
    else if (needs_binary_introducer(&field))
      g_string_append(buffers.target_column, "_binary ");
    g_string_append_c(buffers.target_column, *fields_enclosed_by);
    // Perf: escape directly into the target buffer tail, avoiding the
    // intermediate escaped buffer and one full copy of every byte
    gsize used = buffers.target_column->len;
    g_string_set_size(buffers.target_column, used + length * 2 + 1);
    gsize       escaped_len;
    const char *conn_charset = mysql_character_set_name(conn);
    if (charset_is_single_byte(conn_charset) || (charset_is_utf8(conn_charset) && field.charsetnr != 63))
      escaped_len = fused_sql_escape(column, length, buffers.target_column->str + used);
    else
      escaped_len = mysql_real_escape_string(conn, buffers.target_column->str + used, column, length);
    g_string_set_size(buffers.target_column, used + escaped_len);
    g_string_append_c(buffers.target_column, *fields_enclosed_by);
    if (field.type == MYSQL_TYPE_JSON)
      g_string_append(buffers.target_column, " USING UTF8MB4)");
  }
}

/*
 * ClickHouse reads the data files with FORMAT MySQLDump, which takes a value
 * only as NULL, a number or a quoted string: no introducer, no hex literal and
 * no CONVERT(). ClickHouse strings are bytes, so binary, JSON and native text
 * values are all written as quoted strings, and --hex-blob does not apply.
 */
static void write_clickhouse_column_into_string(MYSQL *conn, gchar *column, MYSQL_FIELD field, gulong length, struct thread_data_buffers buffers, gboolean native_text)
{
  (void)conn;
  (void)native_text;
  if (!column)
  {
    g_string_append(buffers.target_column, "NULL");
  }
  else if (field_is_unquoted_numeric(&field))
  {
    g_string_append(buffers.target_column, column);
  }
  else
  {
    g_string_append_c(buffers.target_column, *fields_enclosed_by);
    gsize used = buffers.target_column->len;
    g_string_set_size(buffers.target_column, used + length * 2 + 1);
    g_string_set_size(buffers.target_column, used + fused_clickhouse_escape(column, length, buffers.target_column->str + used));
    g_string_append_c(buffers.target_column, *fields_enclosed_by);
  }
}

// Applies apply or constant to the value of buffers.column, already written in
// the output format
static void apply_sql_function(MYSQL *conn, MYSQL_FIELD field, gulong *length, struct thread_data_buffers buffers, void write_column_into_string(MYSQL *, gchar *, MYSQL_FIELD, gulong, struct thread_data_buffers, gboolean), struct function_pointer *f, gboolean native_text)
{
  if (output_format == LOAD_DATA || output_format == CSV)
  {
    // The function is in the SET clause, see append_load_data_columns(). constant
    // does not use the value of the column, so it is not written
    if (f->function == &constant_function)
    {
      g_string_set_size(buffers.column, 0);
      write_column_into_string(conn, NULL, field, 0, buffers, native_text);
    }
    return;
  }
  f->function(buffers.column_mask, buffers.column->str, length, f);
  trace("Buffer.column_mask changed: %s", buffers.column_mask->str);
  g_string_assign(buffers.column, buffers.column_mask->str);
}

static void write_column_into_string_with_terminated_by(MYSQL *conn, gchar *column_i, MYSQL_FIELD field, gulong length, struct thread_data_buffers buffers, void write_column_into_string(MYSQL *, gchar *, MYSQL_FIELD, gulong, struct thread_data_buffers, gboolean), GList *anonymized_function_list, gchar *terminated_by, gboolean native_text)
{
  struct function_pointer *f = anonymized_function_list ? anonymized_function_list->data : NULL;
  gchar                   *column = column_i;
  gulong                   rlength = length;

  if (!f)
  {
    // Perf: without masking functions the column goes straight into the row
    // buffer, skipping the intermediate column buffer and one full copy of
    // every byte
    struct thread_data_buffers direct = buffers;
    direct.target_column = buffers.row;
    write_column_into_string(conn, column_i, field, rlength, direct, native_text);
    g_string_append(buffers.row, terminated_by);
    return;
  }
  g_string_set_size(buffers.column, 0);
  g_string_set_size(buffers.column_mask, 0);

  //  if (row)
  //    column=row;
  {
    if (f->is_pre)
    {
      // apply and constant as they alter the data
      write_column_into_string(conn, column, field, rlength, buffers, native_text);
      trace("Buffer.column initial: %s with column: %s", buffers.column->str, column);
      apply_sql_function(conn, field, &rlength, buffers, write_column_into_string, f, native_text);
      trace("Buffer.column final: %s", buffers.column->str);
    }
    else
    {
      trace("Buffer.column initial: %s with column: %s", buffers.column->str, column);
      if (f->function(buffers.column_mask, column, &rlength, f))
        write_column_into_string(conn, buffers.column_mask->str, field, buffers.column_mask->len, buffers, native_text);
      else
        write_column_into_string(conn, NULL, field, 0, buffers, native_text);
      trace("Buffer.column final: %s and Buffer.column_mask: %s", buffers.column->str, buffers.column_mask->str);
    }

    anonymized_function_list = anonymized_function_list->next;
    f = anonymized_function_list ? anonymized_function_list->data : NULL;
    column = buffers.column->str;
    while (f)
    {
      if (f->is_pre)
      {
        // apply and constant as they alter the data
        trace("Buffer.column initial: %s with column: %s", buffers.column->str, column);
        apply_sql_function(conn, field, &rlength, buffers, write_column_into_string, f, native_text);
        trace("Buffer.column final: %s", buffers.column->str);
      }
      else
      {
        trace("Buffer.column initial: %s with column: %s", buffers.column->str, column);
        if (f->function(buffers.column_mask, buffers.column->str, &rlength, f))
          g_string_assign(buffers.column, buffers.column_mask->str);
        else
        {
          g_string_set_size(buffers.column, 0);
          write_column_into_string(conn, NULL, field, 0, buffers, native_text);
        }
        trace("Buffer.column final: %s and Buffer.column_mask: %s", buffers.column->str, buffers.column_mask->str);
      }
      anonymized_function_list = anonymized_function_list->next;
      f = anonymized_function_list ? anonymized_function_list->data : NULL;
      column = buffers.column->str;
    }
  }
  // Perf: Use g_string_append_len with known length to avoid strlen()
  g_string_append_len(buffers.row, buffers.column->str, buffers.column->len);
  g_string_append(buffers.row, terminated_by);

  //  if (column && column != row)
  //    g_free(column);
}

static void write_row_into_string(MYSQL *conn, struct db_table *dbt, MYSQL_ROW row, MYSQL_FIELD *fields, gulong *lengths, guint num_fields, const gboolean *native_text, struct thread_data_buffers buffers, void write_column_into_string(MYSQL *, gchar *, MYSQL_FIELD, gulong, struct thread_data_buffers, gboolean))
{
  guint i = 0;
  g_string_append(buffers.row, lines_starting_by);

  for (i = 0; i < num_fields - 1; i++)
  {
    write_column_into_string_with_terminated_by(conn, row[i], fields[i], lengths[i], buffers, write_column_into_string, get_anonymized_functions_of_column(dbt, &fields[i]), fields_terminated_by, native_text && native_text[i]);
  }
  write_column_into_string_with_terminated_by(conn, row[i], fields[i], lengths[i], buffers, write_column_into_string, get_anonymized_functions_of_column(dbt, &fields[i]), lines_terminated_by, native_text && native_text[i]);
}

// Use atomic operation instead of mutex for lock-free row counting
// __sync_fetch_and_add compiles to LOCK XADD on x86_64 or LDXR/STXR on ARM64
void update_dbt_rows(struct db_table *dbt, guint64 num_rows)
{
  __sync_fetch_and_add(&dbt->rows, num_rows);
}

// Thread-local batched row counter update
// Accumulates rows in thread-local storage and flushes every 10K rows
// This reduces atomic operations from millions to thousands
#define ROW_BATCH_FLUSH_THRESHOLD 10000

void update_dbt_rows_batched(struct thread_data *td, struct db_table *dbt, guint64 num_rows)
{
  // If switching tables, flush previous table's count first
  if (td->local_row_count_dbt != NULL && td->local_row_count_dbt != dbt)
  {
    if (td->local_row_count > 0)
    {
      __sync_fetch_and_add(&td->local_row_count_dbt->rows, td->local_row_count);
      td->local_row_count = 0;
    }
  }

  td->local_row_count_dbt = dbt;
  td->local_row_count += num_rows;

  // Flush to shared counter when threshold reached
  if (td->local_row_count >= ROW_BATCH_FLUSH_THRESHOLD)
  {
    __sync_fetch_and_add(&dbt->rows, td->local_row_count);
    td->local_row_count = 0;
  }
}

// Flush any remaining thread-local row count (call at end of table processing)
void flush_dbt_rows(struct thread_data *td)
{
  if (td->local_row_count_dbt != NULL && td->local_row_count > 0)
  {
    __sync_fetch_and_add(&td->local_row_count_dbt->rows, td->local_row_count);
    td->local_row_count = 0;
    td->local_row_count_dbt = NULL;
  }
}

static void close_file(struct table_job *tj, struct table_job_file *tjf)
{
  if (tjf->file >= 0)
  {
    m_close(tj->td->thread_id, tjf->file, tjf->filename, tj->filesize, tj->dbt);
    tjf->file = -1;
    g_free(tjf->filename);
    tjf->filename = NULL;
  }
}

void close_table_job_files(struct table_job *tj)
{
  switch (output_format)
  {
    case LOAD_DATA:
    case CSV:
    case CLICKHOUSE:
      close_file(tj, tj->sql);
      break;
    case SQL_INSERT:
      break;
  }
  close_file(tj, tj->rows);

  tj->filesize = 0;
  tj->st_in_file = 0;

  tj->num_rows_of_last_run = 0;
}

static void reopen_files(struct table_job *tj)
{
  close_table_job_files(tj);
  switch (output_format)
  {
    case LOAD_DATA:
    case CSV:
      if (update_files_on_table_job(tj))
      {
        write_load_data_statement(tj);
        write_header(tj);
      }
      break;
    case CLICKHOUSE:
      if (update_files_on_table_job(tj))
      {
        write_clickhouse_statement(tj);
        write_header(tj);
      }
      break;
    case SQL_INSERT:
      update_files_on_table_job(tj);
      break;
  }
}

// native_text[i] is TRUE when the values of fields[i] are written as text
static void write_rows_into_file(MYSQL *conn, MYSQL_RES *result, struct table_job *tj, MYSQL_FIELD *fields, guint num_fields, const gboolean *native_text)
{
  struct db_table *dbt = tj->dbt;
  MYSQL_ROW        row;
  g_string_set_size(tj->td->thread_data_buffers.statement, 0);
  g_string_set_size(tj->td->thread_data_buffers.row, 0);
  g_string_set_size(tj->td->thread_data_buffers.escaped, 0);
  gulong *lengths = NULL;
  guint64 num_rows = 0;
  guint64 num_rows_st = 0;
  void (*write_column_into_string)(MYSQL *, gchar *, MYSQL_FIELD, gulong, struct thread_data_buffers, gboolean) = write_sql_column_into_string;
  switch (output_format)
  {
    case LOAD_DATA:
    case CSV:
      write_column_into_string = write_load_data_column_into_string;
      if (dbt->load_data_suffix == NULL)
      {
        g_mutex_lock(dbt->write_mutex);
        if (dbt->load_data_suffix == NULL)
        {
          initialize_load_data_statement_suffix(tj->dbt, fields, num_fields);
          if (include_header)
            initialize_load_data_header(tj->dbt, fields, num_fields);
        }
        g_mutex_unlock(dbt->write_mutex);
      }
      if (update_files_on_table_job(tj))
      {
        write_load_data_statement(tj);
        write_header(tj);
      }
      break;
    case CLICKHOUSE:
      write_column_into_string = write_clickhouse_column_into_string;
      if (tj->rows->file < 0)
      {
        update_files_on_table_job(tj);
      }
      if (dbt->load_data_suffix == NULL)
      {
        g_mutex_lock(dbt->write_mutex);
        if (dbt->load_data_suffix == NULL)
          initialize_clickhouse_statement_suffix(tj->dbt, fields, num_fields);
        g_mutex_unlock(dbt->write_mutex);
      }
      if (dbt->insert_statement == NULL)
      {
        g_mutex_lock(dbt->write_mutex);
        if (dbt->insert_statement == NULL)
          build_insert_statement(dbt, fields, num_fields);
        g_mutex_unlock(dbt->write_mutex);
      }
      if (!tj->st_in_file)
      {
        initialize_sql_statement(tj->td->thread_data_buffers.statement);
        write_clickhouse_statement(tj);
      }
      g_string_append(tj->td->thread_data_buffers.statement, dbt->insert_statement->str);
      break;
    case SQL_INSERT:
      if (tj->rows->file < 0)
      {
        update_files_on_table_job(tj);
      }
      if (dbt->insert_statement == NULL)
      {
        g_mutex_lock(dbt->write_mutex);
        if (dbt->insert_statement == NULL)
          build_insert_statement(dbt, fields, num_fields);
        g_mutex_unlock(dbt->write_mutex);
      }
      if (!tj->st_in_file)
        initialize_sql_statement(tj->td->thread_data_buffers.statement);
      g_string_append(tj->td->thread_data_buffers.statement, dbt->insert_statement->str);
      break;
  }

  message_dumping_data(tj);
  // Perf: Use monotonic time instead of GDateTime to eliminate allocations
  // g_get_monotonic_time() returns microseconds with zero allocation overhead
  gint64 last_progress_time = g_get_monotonic_time();
  while ((row = mysql_fetch_row(result)))
  {
    // Uncomment next line if you need to simulate a slow read which is useful when calculate the chunk size
    //    g_usleep(1);
    lengths = mysql_fetch_lengths(result);
    num_rows++;
    // prepare row into statement_row
    write_row_into_string(conn, dbt, row, fields, lengths, num_fields, native_text, tj->td->thread_data_buffers, write_column_into_string);

    // if row exceeded statement_size then FLUSH buffer to disk
    if (tj->td->thread_data_buffers.statement->len + tj->td->thread_data_buffers.row->len + 1 > statement_size)
    {
      if (num_rows_st == 0)
      {
        g_string_append(tj->td->thread_data_buffers.statement, tj->td->thread_data_buffers.row->str);
        g_string_set_size(tj->td->thread_data_buffers.row, 0);
        emit_dump_write_event(G_LOG_LEVEL_WARNING, "row exceeded statement size",
            "warning", tj, tj->rows->filename, 0);
        g_warning("Row bigger than statement_size for %s.%s", dbt->database->source_database,
            dbt->table);
      }
      g_string_append(tj->td->thread_data_buffers.statement, statement_terminated_by);
      if (!write_statement(tj->rows->file, &(tj->filesize), tj->td->thread_data_buffers.statement, dbt))
      {
        emit_dump_write_event(G_LOG_LEVEL_CRITICAL, "failed to write chunk statement",
            "failed", tj, tj->rows->filename, errno);
        g_critical("Fail to write on %s", tj->rows->filename);
        return;
      }
      update_dbt_rows_batched(tj->td, dbt, num_rows);
      tj->num_rows_of_last_run += num_rows;
      num_rows = 0;
      num_rows_st = 0;
      tj->st_in_file++;
      // initilize buffer if needed (INSERT INTO)
      if (output_format == SQL_INSERT || output_format == CLICKHOUSE)
      {
        g_string_append(tj->td->thread_data_buffers.statement, dbt->insert_statement->str);
      }
      // Perf: Zero-allocation time check using monotonic time
      gint64 now_time = g_get_monotonic_time();
      if ((now_time - last_progress_time) / G_TIME_SPAN_SECOND > 4)
      {
        last_progress_time = now_time;
        message_dumping_data(tj);
      }

      check_pause_resume(tj->td);
      if (shutdown_triggered)
      {
        return;
      }
    }
    // if file size exceeded limit, we need to rotate
    if (dbt->chunk_filesize && (guint)ceil((float)tj->filesize / 1024 / 1024) >
                                   dbt->chunk_filesize)
    {
      tj->sub_part++;
      reopen_files(tj);
      if (output_format == SQL_INSERT)
      {
        initialize_sql_statement(tj->td->thread_data_buffers.statement);
        g_string_append(tj->td->thread_data_buffers.statement, dbt->insert_statement->str);
      }
    }
    //
    // write row to buffer
    if (num_rows_st && (output_format == SQL_INSERT || output_format == CLICKHOUSE))
      g_string_append(tj->td->thread_data_buffers.statement, row_delimiter);
    // Perf: Use g_string_append_len with known row->len to avoid strlen()
    g_string_append_len(tj->td->thread_data_buffers.statement, tj->td->thread_data_buffers.row->str, tj->td->thread_data_buffers.row->len);
    if (tj->td->thread_data_buffers.row->len > 0)
      num_rows_st++;
    g_string_set_size(tj->td->thread_data_buffers.row, 0);
  }
  update_dbt_rows_batched(tj->td, dbt, num_rows);
  flush_dbt_rows(tj->td);  // Flush remaining count at end of table chunk
  tj->num_rows_of_last_run += num_rows;
  if (num_rows_st > 0 && tj->td->thread_data_buffers.statement->len > 0)
  {
    if (output_format == SQL_INSERT || output_format == CLICKHOUSE)
      g_string_append(tj->td->thread_data_buffers.statement, statement_terminated_by);
    if (!write_statement(tj->rows->file, &(tj->filesize), tj->td->thread_data_buffers.statement, dbt))
    {
      emit_dump_write_event(G_LOG_LEVEL_CRITICAL, "failed to write final chunk statement",
          "failed", tj, tj->rows->filename, errno);
      g_critical("Fail to write on %s", tj->rows->filename);
      return;
    }
    tj->st_in_file++;
  }
  // Note: No cleanup needed - g_get_monotonic_time() has zero allocations

  //  g_string_free(statement, TRUE);
  //  g_string_free(escaped, TRUE);
  //  g_string_free(statement_row, TRUE);
  return;
}

void write_result_into_file(MYSQL *conn, MYSQL_RES *result, struct table_job *tj)
{
  guint        num_fields = mysql_num_fields(result);
  MYSQL_FIELD *fields = mysql_fetch_fields(result);
  verify_column_types(tj->dbt, fields, num_fields);
  verify_anonymized_function(tj->dbt, fields, num_fields);
  // UUID, INET4 and INET6 only exist on MariaDB
  gboolean *native_text = NULL;
  if (get_product() == SERVER_TYPE_MARIADB)
  {
    native_text = g_new(gboolean, num_fields);
    for (guint i = 0; i < num_fields; i++)
      native_text[i] = is_native_text_field(tj->dbt, &fields[i]);
  }
  write_rows_into_file(conn, result, tj, fields, num_fields, native_text);
  g_free(native_text);
}

// The workers release the metadata locks after each job, so a DDL statement
// that the DDL lock did not block can change the table during the dump
static void explain_table_definition_changed(MYSQL *conn, struct table_job *tj)
{
  if (mysql_errno(conn) == ER_TABLE_DEF_CHANGED)
    g_warning(
        "Thread %d: %s.%s was changed by a DDL statement during the dump, after the consistent snapshot was taken. "
        "Dump it again; the DDL lock, unless --skip-ddl-locks is used or it can not be taken, makes DDL statements wait for the dump",
        tj->td->thread_id, tj->dbt->database->source_database, tj->dbt->table);
}

/*
 * The rows must arrive in the character set that the data files declare:
 * INSERT statements are read after the SET NAMES of their file, and the .dat
 * files with the CHARACTER SET of their LOAD DATA statement. The files of
 * ClickHouse declare none. NULL sends the values as they are stored.
 */
static const gchar *character_set_of_rows()
{
  const gchar *charset = set_names_in_file_by_default;
  if (output_format == LOAD_DATA || output_format == CSV)
    charset = load_data_character_set;
  else if (output_format == CLICKHOUSE)
    charset = set_names_in_conn_by_default;
  return g_ascii_strcasecmp(charset, BINARY_CHARSET) ? charset : "NULL";
}

/* Do actual data chunk reading/writing magic */
void write_table_job_into_file(struct table_job *tj)
{
  MYSQL *conn = tj->td->thrconn;
  char  *query = NULL;

  //  if (throttle_time)
  g_usleep(throttle_time);

  tj->num_rows_of_last_run = 0;

  const gchar *row_charset = character_set_of_rows();
  gboolean     charset_changed = change_character_set_results(conn, row_charset);

  /* Ghm, not sure if this should be statement_size - but default isn't too big
   * for now */
  /* Poor man's database code */
  MYSQL_RES *result = m_use_result(conn, query = g_strdup_printf("SELECT %s %s FROM %s%s%s.%s%s%s %s %s %s %s %s %s %s %s %s %s %s %s", is_mysql_like() ? "/*!40001 SQL_NO_CACHE */" : "", tj->dbt->select_fields ? tj->dbt->select_fields->str : "*", identifier_quote_character_str, tj->dbt->database->source_database, identifier_quote_character_str, identifier_quote_character_str, tj->dbt->table, identifier_quote_character_str, tj->partition ? tj->partition : "", tj->dbt->dump_history ? "FOR SYSTEM_TIME ALL" : "", (tj->where->len || where_option || tj->dbt->where) ? "WHERE" : "", tj->where->len ? tj->where->str : "", (tj->where->len && where_option) ? "AND" : "", where_option ? where_option : "", ((tj->where->len || where_option) && tj->dbt->where) ? "AND" : "", tj->dbt->where ? tj->dbt->where : "", order_by_primary_key && tj->dbt->primary_key_separated_by_comma ? " ORDER BY " : "", order_by_primary_key && tj->dbt->primary_key_separated_by_comma ? tj->dbt->primary_key_separated_by_comma : "", tj->dbt->limit ? "LIMIT" : "", tj->dbt->limit ? tj->dbt->limit : ""), m_warning, "Failed to execute query", NULL);

  if (!result)
  {
    if (!it_is_a_consistent_backup)
    {
      emit_dump_write_event(G_LOG_LEVEL_WARNING, "failed to execute dump query",
          "failed", tj, tj->rows != NULL ? tj->rows->filename : NULL, 0);
      g_warning("Thread %d: Error dumping table (%s.%s) data: %s\nQuery: %s", tj->td->thread_id, tj->dbt->database->source_database, tj->dbt->table,
          mysql_error(conn), query);

      if (mysql_ping(tj->td->thrconn))
      {
        m_connect(tj->td->thrconn);
        // The new connection has no transaction, nor its savepoint
        tj->td->savepoint = FALSE;
        execute_gstring(tj->td->thrconn, set_session);
        if (charset_changed)
          change_character_set_results(tj->td->thrconn, row_charset);
      }
      dump_summary_note_retry();
      emit_dump_write_event(G_LOG_LEVEL_WARNING, "retrying failed dump query",
          "progress", tj, tj->rows != NULL ? tj->rows->filename : NULL, 0);
      g_warning("Thread %d: Retrying last failed executed statement", tj->td->thread_id);

      result = m_use_result(conn, query, NULL, "Failed to execute query on second try", NULL);
      if (!result)
      {
        explain_table_definition_changed(conn, tj);
        goto cleanup;
      }
    }
    else
    {
      explain_table_definition_changed(conn, tj);
      goto cleanup;
    }
  }

  /* Poor man's data dump code */
  write_result_into_file(conn, result, tj);

  if (mysql_errno(conn))
  {
    emit_dump_write_event(G_LOG_LEVEL_CRITICAL, "could not read table data during dump",
        "failed", tj, tj->rows->filename, mysql_errno(conn));
    g_critical("Thread %d: Could not read data from %s.%s to write on %s at byte %.0f: %s", tj->td->thread_id, tj->dbt->database->source_database, tj->dbt->table, tj->rows->filename, tj->filesize,
        mysql_error(conn));
    errors++;
    explain_table_definition_changed(conn, tj);
    if (mysql_ping(tj->td->thrconn))
    {
      if (!it_is_a_consistent_backup)
      {
        emit_dump_write_event(G_LOG_LEVEL_WARNING, "reconnecting dump thread after read error",
            "progress", tj, tj->rows->filename, 0);
        g_warning("Thread %d: Reconnecting due errors", tj->td->thread_id);
        m_connect(tj->td->thrconn);
        // The new connection has no transaction, nor its savepoint
        tj->td->savepoint = FALSE;
        execute_gstring(tj->td->thrconn, set_session);
      }
    }
  }

cleanup:
  g_free(query);

  if (result)
  {
    mysql_free_result(result);
  }
  if (charset_changed)
    restore_character_set_results(conn);
}
