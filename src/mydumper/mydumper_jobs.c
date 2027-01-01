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

#include "mydumper/mydumper_jobs.h"

#include "mydumper/mydumper.h"
#include "mydumper/mydumper_common.h"
#include "mydumper/mydumper_database.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_start_dump.h"
#include "mydumper/mydumper_working_thread.h"
#include "mydumper/mydumper_write.h"
#include "logging.h"

/* Program options */
gboolean      dump_triggers = FALSE;
gboolean      ignore_generated_fields = FALSE;
gboolean      bulk_metadata_prefetch = FALSE;
gboolean      skip_definer = FALSE;
gchar        *replace_definer = NULL;
static gchar *replace_definer_str = NULL;

static void emit_dump_object_job_event(GLogLevelFlags level, const gchar *message, const gchar *event, const gchar *phase, const gchar *status, guint thread_id, const gchar *db, const gchar *table, const gchar *filename)
{
  gchar *thread_id_text = NULL;

  if (!machine_log_json_enabled())
  {
    return;
  }

  thread_id_text = g_strdup_printf("%u", thread_id);
  machine_log_event(G_LOG_DOMAIN, level,
      "MESSAGE", message,
      "EVENT", event,
      "PHASE", phase,
      "STATUS", status,
      "THREAD_ID", thread_id_text,
      "DB", db != NULL ? db : "",
      "TABLE", table != NULL ? table : "",
      "FILENAME", filename != NULL ? filename : "",
      "FATAL", (level & (G_LOG_LEVEL_ERROR | G_LOG_LEVEL_CRITICAL)) != 0U ? "true" : "false",
      NULL);
  g_free(thread_id_text);
}

static void emit_dump_file_event(GLogLevelFlags level, const gchar *message, const gchar *event, const gchar *phase, const gchar *status, const gchar *db, const gchar *table, const gchar *filename, gint saved_errno)
{
  gchar *errno_text = NULL;

  if (!machine_log_json_enabled())
  {
    return;
  }

  errno_text = g_strdup_printf("%d", saved_errno);
  machine_log_event(G_LOG_DOMAIN, level,
      "MESSAGE", message,
      "EVENT", event,
      "PHASE", phase,
      "STATUS", status,
      "DB", db != NULL ? db : "",
      "TABLE", table != NULL ? table : "",
      "FILENAME", filename != NULL ? filename : "",
      "ERROR_CODE", errno_text,
      "RETRYABLE", "false",
      "FATAL", (level & (G_LOG_LEVEL_ERROR | G_LOG_LEVEL_CRITICAL)) != 0U ? "true" : "false",
      NULL);
  g_free(errno_text);
}

extern gchar *table_engine_for_view_dependency;
extern gchar *case_sensitive_prefix;
extern gchar *case_sensitive_suffix;
// Shared variables
int (*m_open)(char **filename, const char *);

void initialize_jobs()
{
  initialize_database();
  if (ignore_generated_fields)
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_WARNING,
          "MESSAGE", "generated field queries will be skipped",
          "EVENT", "dump_config",
          "PHASE", "startup",
          "STATUS", "warning",
          "FATAL", "false",
          NULL);
    }
    g_warning("Queries related to generated fields are not going to be executed. It will lead to restoration issues if you have generated columns");
  }

  if (replace_definer)
    replace_definer_str = g_strdup_printf("DEFINER=%s", replace_definer);
}

static gchar *get_checksum(MYSQL *conn, struct database *database, char *table, gchar *fun(MYSQL *, gchar *, gchar *))
{
  gchar *checksum = fun(conn, database->source_database, table);
  if (!checksum)
    checksum = g_strdup("0");
  return checksum;
}

// The columns are NAME, PATH, ZIP_PAGE_SIZE and ENCRYPTION. ZIP_PAGE_SIZE is
// the FILE_BLOCK_SIZE of a compressed tablespace and 0 otherwise; FS_BLOCK_SIZE
// is the block size of the filesystem, not of the tablespace (#2461).
// MySQL 5.7 has no ENCRYPTION column; 8.0 and later share the same tables.
static gchar *get_tablespace_query()
{
  if (server_support_tablespaces())
  {
    if (get_major() == 5 && get_secondary() == 7)
      return g_strdup("select NAME, PATH, ZIP_PAGE_SIZE, 'N' from information_schema.INNODB_SYS_TABLESPACES join information_schema.INNODB_SYS_DATAFILES using (space) where SPACE_TYPE='General' and NAME != 'mysql';");
    if (get_major() >= 8)
      return g_strdup("select NAME,PATH,ZIP_PAGE_SIZE,ENCRYPTION from information_schema.INNODB_TABLESPACES join information_schema.INNODB_DATAFILES using (space) where SPACE_TYPE='General' and NAME != 'mysql';");
  }
  return NULL;
}

static void write_tablespace_definition_into_file(MYSQL *conn, char *filename)
{
  char     *query = NULL;
  MYSQL_ROW row;
  int       outfile = m_open(&filename, "w");
  if (!outfile)
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not create output file",
        "dump_file", "write_tablespace", "failed",
        NULL, NULL, filename, errno);
    g_critical("Error: Could not create output file %s (%d)",
        filename, errno);
    errors++;
    return;
  }
  query = get_tablespace_query();
  if (query == NULL)
  {
    emit_dump_file_event(G_LOG_LEVEL_WARNING, "tablespace not supported on server version",
        "dump_tablespace", "write_tablespace", "cancelled",
        NULL, NULL, filename, 0);
    g_warning("Tablespace requested, but not possible due to server version not supported");
    return;
  }
  MYSQL_RES *result = m_store_result_critical(conn, query, "Error dumping create tablespace", NULL);
  g_free(query);
  if (!result)
    return;

  GString *statement = g_string_sized_new(statement_size);
  initialize_sql_statement(statement);

  while ((row = mysql_fetch_row(result)))
  {
    g_string_append_printf(statement, "CREATE TABLESPACE %c%s%c ADD DATAFILE '%s'", identifier_quote_character, row[0], identifier_quote_character, row[1]);
    if (row[2] && g_strcmp0(row[2], "0"))
      g_string_append_printf(statement, " FILE_BLOCK_SIZE = %s", row[2]);
    if (row[3] && !g_ascii_strcasecmp(row[3], "Y"))
      g_string_append(statement, " ENCRYPTION = 'Y'");
    g_string_append(statement, " ENGINE=INNODB;\n");
    if (!write_data(outfile, statement))
    {
      emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write tablespace data",
          "dump_tablespace", "write_tablespace", "failed",
          NULL, row[0], filename, errno);
      g_critical("Could not write tablespace data for %s", row[0]);
      errors++;
      return;
    }
    g_string_set_size(statement, 0);
  }
  g_string_free(statement, TRUE);
}

static void write_schema_definition_into_file(MYSQL *conn, struct database *database, char *filename)
{
  int outfile = 0;

  outfile = m_open(&filename, "w");

  if (!outfile)
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not create output file",
        "dump_schema", "create_database_schema", "failed",
        database->source_database, NULL, filename, errno);
    g_critical("Error: DB: %s Could not create output file %s (%d)", database->source_database,
        filename, errno);
    errors++;
    return;
  }

  GString *statement = g_string_sized_new(statement_size);
  initialize_sql_statement(statement);
  // --use-information-schema: servers like ClickHouse, without IF NOT EXISTS
  // on SHOW CREATE DATABASE
  char         *query = g_strdup_printf(use_information_schema ? "SHOW CREATE DATABASE %c%s%c" : "SHOW CREATE DATABASE IF NOT EXISTS %c%s%c", identifier_quote_character, database->source_database, identifier_quote_character);
  struct M_ROW *mr = m_store_result_row(conn, query, m_critical, m_warning, "Error dumping create database (%s)", database->source_database);
  g_free(query);
  if (!mr->res)
  {
    m_store_result_row_free(mr);
    return;
  }

  /* There should never be more than one row */
  const gchar *create_database = NULL;
  gboolean     quote_not_found;
  if (use_information_schema)
  {
    /* ClickHouse sends the statement alone, in the last column, and quotes
       the identifiers only when they need it: the check is that the other
       quote character was not used */
    create_database = mr->row ? mr->row[mysql_num_fields(mr->res) - 1] : NULL;
    quote_not_found = !create_database ||
                      (!strstr(create_database, identifier_quote_character_str) &&
                          strchr(create_database, identifier_quote_character == BACKTICK ? '"' : '`'));
  }
  else
  {
    create_database = mr->row ? mr->row[1] : NULL;
    quote_not_found = !create_database || !strstr(create_database, identifier_quote_character_str);
  }
  if (quote_not_found)
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "identifier quote not found in create database output",
        "dump_schema", "create_database_schema", "failed",
        database->source_database, NULL, filename, 0);
    g_critical("Identifier quote [%s] not found when fetching %s",
        identifier_quote_character_str, database->source_database);
    errors++;
  }
  if (create_database)
    g_string_append(statement, create_database);
  g_string_append(statement, ";\n");
  if (!write_data(outfile, statement))
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write create database",
        "dump_schema", "create_database_schema", "failed",
        database->source_database, NULL, filename, errno);
    g_critical("Could not write create database for %s", database->source_database);
    errors++;
  }
  m_close(0, outfile, filename, 1, NULL);
  g_string_free(statement, TRUE);
  m_store_result_row_free(mr);

  if (!database->checksum.skip_schema)
    database->checksum.schema = get_checksum(conn, database, NULL, checksum_database_defaults);
  return;
}

static void write_table_definition_into_file(MYSQL *conn, struct db_table *dbt, char *filename)
{
  int   outfile;
  char *query = NULL;
  outfile = m_open(&filename, "w");

  if (!outfile)
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not create output file",
        "dump_schema", "create_table_schema", "failed",
        dbt->database->source_database, dbt->table, filename, errno);
    g_critical("Error: DB: %s Could not create output file %s (%d)", dbt->database->source_database,
        filename, errno);
    errors++;
    return;
  }

  GString *statement = g_string_sized_new(statement_size);

  initialize_header_in_gstring(statement, set_names_in_file_for_sct);
  if (!g_strcmp0(set_names_in_conn_for_sct, AUTO_CHARSET))
  {
    if (dbt->character_set)
      execute_set_names(conn, dbt->character_set);
  }
  else
    execute_set_names(conn, set_names_in_conn_for_sct);

  if (!write_data(outfile, statement))
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write schema header",
        "dump_schema", "create_table_schema", "failed",
        dbt->database->source_database, dbt->table, filename, errno);
    g_critical("Could not write schema data for %s.%s", dbt->database->source_database, dbt->table);
    errors++;
    return;
  }

  query = g_strdup_printf("SHOW CREATE TABLE %c%s%c.%c%s%c", identifier_quote_character, dbt->database->source_database, identifier_quote_character, identifier_quote_character, dbt->table, identifier_quote_character);
  struct M_ROW *mr = m_store_result_row(conn, query, m_critical, m_warning, "Error dumping schemas (%s.%s)", dbt->database->source_database, dbt->table);
  g_free(query);
  if (!mr->res)
  {
    m_store_result_row_free(mr);
    goto end;
  }

  g_string_set_size(statement, 0);

  if (schema_sequence_fix)
  {
    gchar *create_table = NULL;
    g_string_append(statement, create_table = filter_sequence_schemas(mr->row[1]));
    g_free(create_table);
  }
  else
  {
    // --use-information-schema: ClickHouse sends the statement alone
    g_string_append(statement, mr->row[use_information_schema ? mysql_num_fields(mr->res) - 1 : 1]);
  }
  m_store_result_row_free(mr);

  g_string_append(statement, ";\n");

  GString *alter_table_statement = g_string_sized_new(statement_size);
  GString *alter_table_constraint_statement = g_string_sized_new(statement_size);
  GString *create_table_statement = g_string_sized_new(statement_size);
  if (!dbt->is_view && !dbt->is_transactional && trx_tables && sync_thread_lock_mode != NO_LOCK)
  {
    m_critical("Non transactional table found: `%s`.`%s` on a consistent backup attempt. Restart backup using --trx-tables=0 to indicate that you have non transactional tables.", dbt->database->source_database, dbt->table);
  }
  else if (!dbt->is_view && !dbt->is_transactional && non_transactional_tables_unlocked)
  {
    g_warning("Non transactional table `%s`.`%s` is not locked with --sync-thread-lock-mode=SNAP_CLONE, its data might not be consistent with the snapshot", dbt->database->source_database, dbt->table);
  }

  if (SKIP_FILTER_IS_SET(&skip_indexes) || SKIP_FILTER_IS_SET(&skip_constraints))
  {
    // Nothing is moved to ALTER TABLE: what --skip-indexes and
    // --skip-constraints match is removed from the CREATE TABLE (#2469)
    split_create_table_statement(statement->str, create_table_statement, alter_table_statement, alter_table_constraint_statement, dbt->table, 0, &skip_indexes, &skip_constraints, NULL, NULL, NULL);
    if (!write_data(outfile, create_table_statement))
    {
      emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write table schema",
          "dump_schema", "create_table_schema", "failed",
          dbt->database->source_database, dbt->table, filename, errno);
      g_critical("Could not write schema for %s.%s", dbt->database->source_database, dbt->table);
      errors++;
    }
  }
  else
  {
    if (!write_data(outfile, statement))
    {
      emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write table schema",
          "dump_schema", "create_table_schema", "failed",
          dbt->database->source_database, dbt->table, filename, errno);
      g_critical("Could not write schema for %s.%s", dbt->database->source_database, dbt->table);
      errors++;
    }
  }
  m_close(0, outfile, filename, 1, dbt);
  g_string_free(statement, TRUE);
  g_string_free(alter_table_statement, TRUE);
  g_string_free(alter_table_constraint_statement, TRUE);
  g_string_free(create_table_statement, TRUE);

  if (!dbt->checksum.skip_schema)
    dbt->checksum.schema = get_checksum(conn, dbt->database, dbt->table, checksum_table_structure);

  if (!dbt->checksum.skip_index)
    dbt->checksum.index = get_checksum(conn, dbt->database, dbt->table, checksum_table_indexes);

end:
  execute_set_names(conn, set_names_in_conn_by_default);
  // SET NAMES changed it, and this thread reads rows next
  restore_character_set_results(conn);

  return;
}

static void write_triggers_definition_into_file(MYSQL *conn, MYSQL_RES *result, struct database *database, gchar *message, int outfile)
{
  MYSQL_ROW row;
  gchar    *query = NULL;
  gchar   **splited_st = NULL;
  GString  *statement = g_string_sized_new(statement_size);
  GString  *create_trigger = g_string_sized_new(statement_size);
  initialize_sql_statement(statement);

  if (!write_data(outfile, statement))
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write triggers header",
        "dump_triggers", "create_triggers", "failed",
        database->source_database, NULL, NULL, errno);
    g_critical("Could not write triggers for %s", message);
    errors++;
    return;
  }

  while ((row = mysql_fetch_row(result)))
  {
    set_charset(statement, row[8], row[9]);
    if (!write_data(outfile, statement))
    {
      emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write triggers data",
          "dump_triggers", "create_triggers", "failed",
          database->source_database, row[0], NULL, errno);
      g_critical("Could not write triggers data for %s", message);
      errors++;
      return;
    }
    g_string_set_size(statement, 0);
    gboolean      charset_changed = change_character_set_results(conn, "NULL");
    struct M_ROW *mr = m_store_result_single_row(conn, query = g_strdup_printf("SHOW CREATE TRIGGER %c%s%c.%c%s%c", identifier_quote_character, database->source_database, identifier_quote_character, identifier_quote_character, row[0], identifier_quote_character),
        "Failed to execute SHOW CREATE TRIGGER %s.%s", database->source_database, row[0]);
    if (charset_changed)
      restore_character_set_results(conn);
    g_free(query);
    if (mr->row)
    {
      g_string_append_printf(statement, "DROP TRIGGER IF EXISTS %c%s%c;\n",
          identifier_quote_character, row[0], identifier_quote_character);
      g_string_set_size(create_trigger, 0);
      g_string_append_printf(create_trigger, "%s", mr->row[2]);

      update_definer(create_trigger, replace_definer_str, skip_definer);

      splited_st = g_strsplit(create_trigger->str, "\n", 0);
      g_string_printf(create_trigger, "%s", g_strjoinv(" \n", splited_st));
      g_strfreev(splited_st);
      set_object_variable(statement, "SQL_MODE", mr->row[1]);
      g_string_append(statement, create_trigger->str);
      g_string_append(statement, ";\n");
      restore_object_variable(statement, "SQL_MODE");
      restore_charset(statement);
      if (!write_data(outfile, statement))
      {
        emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write trigger definition",
            "dump_triggers", "create_triggers", "failed",
            database->source_database, row[0], NULL, errno);
        g_critical("Could not write triggers data for %s", message);
        errors++;
        return;
      }
    }
    m_store_result_row_free(mr);
    g_string_set_size(statement, 0);
  }
  g_string_free(create_trigger, TRUE);
  g_string_free(statement, TRUE);
  return;
}

static void write_triggers_definition_into_file_from_dbt(MYSQL *conn, struct db_table *dbt, char *filename)
{
  int   outfile;
  char *query = NULL;

  outfile = m_open(&filename, "w");

  if (!outfile)
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not create output file",
        "dump_triggers", "create_triggers", "failed",
        dbt->database->source_database, dbt->table, filename, errno);
    g_critical("Error: DB: %s Could not create output file %s (%d)", dbt->database->source_database,
        filename, errno);
    errors++;
    return;
  }

  // get triggers
  query = g_strdup_printf("SHOW TRIGGERS FROM %c%s%c WHERE %cTable%c = '%s'", identifier_quote_character, dbt->database->source_database, identifier_quote_character, identifier_quote_character, identifier_quote_character, dbt->table);
  MYSQL_RES *result = m_store_result_critical(conn, query, "Error dumping triggers (%s.%s)", dbt->database->source_database, dbt->table);
  g_free(query);
  if (!result)
    return;

  gchar *message = g_strdup_printf("%s.%s", dbt->database->source_database, dbt->table);
  write_triggers_definition_into_file(conn, result, dbt->database, message, outfile);
  g_free(message);

  m_close(0, outfile, filename, 1, dbt);
  if (result)
    mysql_free_result(result);
  if (!dbt->checksum.skip_trigger)
    dbt->checksum.trigger = get_checksum(conn, dbt->database, dbt->table, checksum_trigger_structure);
  return;
}

void write_triggers_definition_into_file_from_database(MYSQL *conn, struct database *database, char *filename)
{
  int outfile = m_open(&filename, "w");

  if (!outfile)
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not create output file",
        "dump_triggers", "create_triggers", "failed",
        database->source_database, NULL, filename, errno);
    g_critical("Error: DB: %s Could not create output file %s (%d)", database->source_database,
        filename, errno);
    errors++;
    return;
  }

  // get triggers
  gchar     *query = g_strdup_printf("SHOW TRIGGERS FROM %c%s%c", identifier_quote_character, database->source_database, identifier_quote_character);
  MYSQL_RES *result = m_store_result_critical(conn, query, "Error dumping triggers (%s)", database->source_database);
  g_free(query);
  if (result)
  {
    write_triggers_definition_into_file(conn, result, database, database->source_database, outfile);
    mysql_free_result(result);
    m_close(0, outfile, filename, 1, NULL);
    if (!database->checksum.skip_trigger)
      database->checksum.trigger = get_checksum(conn, database, NULL, checksum_trigger_structure_from_database);
  }
  return;
}

static void write_view_definition_into_file(MYSQL *conn, struct db_table *dbt, char *tmp_table_filename, char *view_filename)
{
  // view_filename can be NULL which indicates that --views-as-tables has been used.

  int       outfile;
  char     *query = NULL;
  MYSQL_ROW row;
  GString  *statement = g_string_sized_new(statement_size);
  initialize_sql_statement(statement);

  if (mysql_select_db(conn, dbt->database->source_database))
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not select database",
        "dump_view", "create_view", "failed",
        dbt->database->source_database, dbt->table, view_filename, 0);
    g_critical("Could not select database: %s (%s)", dbt->database->source_database,
        mysql_error(conn));
    errors++;
    return;
  }

  outfile = m_open(&tmp_table_filename, "w");
  if (!outfile)
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not create output file",
        "dump_view", "create_view_dependency_table", "failed",
        dbt->database->source_database, dbt->table, tmp_table_filename, errno);
    g_critical("Error: DB: %s Could not create output file (%d)", dbt->database->source_database,
        errno);
    errors++;
    return;
  }

  if (!write_data(outfile, statement))
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write view dependency schema",
        "dump_view", "create_view_dependency_table", "failed",
        dbt->database->source_database, dbt->table, tmp_table_filename, errno);
    g_critical("Could not write schema data for %s.%s", dbt->database->source_database, dbt->table);
    errors++;
    return;
  }

  // We create files with CREATE TABLE statements as workaround
  // for view dependencies
  query = g_strdup_printf("SHOW FIELDS FROM %c%s%c.%c%s%c", identifier_quote_character, dbt->database->source_database, identifier_quote_character, identifier_quote_character, dbt->table, identifier_quote_character);
  MYSQL_RES *result = m_store_result_critical(conn, query, "Error dumping schemas (%s.%s)", dbt->database->source_database, dbt->table);
  g_free(query);
  if (!result)
    return;

  g_string_set_size(statement, 0);
  g_string_append_printf(statement, "CREATE TABLE IF NOT EXISTS %c%s%c(\n", identifier_quote_character, dbt->table, identifier_quote_character);
  row = mysql_fetch_row(result);
  gchar *escaped_name = escape_string(conn, row[0]);
  //  escaped_name[strlen(escaped_name)]='\0';
  //  m_replace_char_with_char(identifier_quote_character, fields_escaped_by?*fields_escaped_by:'\\', escaped_name, strlen(escaped_name));
  m_escape_char_with_char(identifier_quote_character, (fields_escaped_by ? *fields_escaped_by : (identifier_quote_character == BACKTICK ? BACKTICK : '\\')), escaped_name, strlen(escaped_name));
  g_string_append_printf(statement, "%c%s%c %s", identifier_quote_character, escaped_name, identifier_quote_character, row[1]);
  g_free(escaped_name);
  while ((row = mysql_fetch_row(result)))
  {
    g_string_append(statement, ",\n");
    escaped_name = escape_string(conn, row[0]);
    m_escape_char_with_char(identifier_quote_character, (fields_escaped_by ? *fields_escaped_by : (identifier_quote_character == BACKTICK ? BACKTICK : '\\')), escaped_name, strlen(escaped_name));
    // type int is used by default, as only the real view type is required when --views-as-tables is used
    g_string_append_printf(statement, "%c%s%c %s", identifier_quote_character, escaped_name, identifier_quote_character, view_filename ? "int" : row[1]);
    g_free(escaped_name);
  }
  g_string_append(statement, "\n) ENGINE=");
  g_string_append(statement, table_engine_for_view_dependency);
  if (get_product() == SERVER_TYPE_PERCONA || get_product() == SERVER_TYPE_MYSQL || get_product() == SERVER_TYPE_RDS || get_product() == SERVER_TYPE_DOLT)
    g_string_append(statement, " /*!50711 ENCRYPTION='N' */");
  g_string_append(statement, ";\n");

  if (result)  // should always be true
    mysql_free_result(result);

  if (!write_data(outfile, statement))
  {
    emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write view dependency table",
        "dump_view", "create_view_dependency_table", "failed",
        dbt->database->source_database, dbt->table, tmp_table_filename, errno);
    g_critical("Could not write view schema for %s.%s", dbt->database->source_database, dbt->table);
    errors++;
  }

  m_close(0, outfile, tmp_table_filename, 1, dbt);
  g_string_set_size(statement, 0);

  // real view
  if (view_filename)
  {
    query = g_strdup_printf("SHOW CREATE VIEW %c%s%c.%c%s%c", identifier_quote_character, dbt->database->source_database, identifier_quote_character, identifier_quote_character, dbt->table, identifier_quote_character);
    gboolean      charset_changed = change_character_set_results(conn, "NULL");
    struct M_ROW *mr = m_store_result_single_row(conn, query, "Error dumping view (%s.%s)", dbt->database->source_database, dbt->table);
    if (charset_changed)
      restore_character_set_results(conn);
    g_free(query);
    if (!mr->res || !mr->row)
    {
      m_store_result_row_free(mr);
      return;
    }

    outfile = m_open(&view_filename, "w");
    if (!outfile)
    {
      emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not create output file",
          "dump_view", "create_view", "failed",
          dbt->database->source_database, dbt->table, view_filename, errno);
      g_critical("Error: DB: %s Could not create output file (%d)", dbt->database->source_database,
          errno);
      errors++;
      return;
    }

    initialize_sql_statement(statement);
    g_string_append_printf(statement, "DROP TABLE IF EXISTS %c%s%c;\n", identifier_quote_character, dbt->table, identifier_quote_character);
    g_string_append_printf(statement, "DROP VIEW IF EXISTS %c%s%c;\n", identifier_quote_character, dbt->table, identifier_quote_character);

    if (!write_data(outfile, statement))
    {
      emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write view preamble",
          "dump_view", "create_view", "failed",
          dbt->database->source_database, dbt->table, view_filename, errno);
      g_critical("Could not write schema data for %s.%s", dbt->database->source_database, dbt->table);
      errors++;
      return;
    }

    g_string_set_size(statement, 0);

    set_charset(statement, mr->row[2], mr->row[3]);

    GString *tmp_statement = g_string_new(mr->row[1]);

    update_definer(tmp_statement, replace_definer_str, skip_definer);

    g_string_append_printf(statement, "%s", tmp_statement->str);
    g_string_free(tmp_statement, TRUE);

    g_string_append(statement, ";\n");
    restore_charset(statement);
    if (!write_data(outfile, statement))
    {
      emit_dump_file_event(G_LOG_LEVEL_CRITICAL, "could not write view definition",
          "dump_view", "create_view", "failed",
          dbt->database->source_database, dbt->table, view_filename, errno);
      g_critical("Could not write schema for %s.%s", dbt->database->source_database, dbt->table);
      errors++;
    }

    m_close(0, outfile, view_filename, 1, dbt);

    if (!dbt->checksum.skip_schema)
      dbt->checksum.schema = get_checksum(conn, dbt->database, dbt->table, checksum_view_structure);
    m_store_result_row_free(mr);
  }
  g_string_free(statement, TRUE);

  return;
}

static void write_sequence_definition_into_file(MYSQL *conn, struct db_table *dbt, char *filename)
{
  int      outfile;
  char    *query = NULL;
  GString *statement = g_string_sized_new(statement_size);
  initialize_sql_statement(statement);

  mysql_select_db(conn, dbt->database->source_database);

  outfile = m_open(&filename, "w");

  if (!outfile)
  {
    g_critical("Error: DB: %s Could not create output file (%d)", dbt->database->source_database,
        errno);
    errors++;
    return;
  }

  // DROP TABLE works for sequences
  g_string_append_printf(statement, "DROP TABLE IF EXISTS %c%s%c;\n", identifier_quote_character, dbt->table, identifier_quote_character);
  g_string_append_printf(statement, "DROP VIEW IF EXISTS %c%s%c;\n", identifier_quote_character, dbt->table, identifier_quote_character);

  if (!write_data(outfile, statement))
  {
    g_critical("Could not write schema data for %s.%s", dbt->database->source_database, dbt->table);
    errors++;
    return;
  }

  query = g_strdup_printf("SHOW CREATE SEQUENCE %c%s%c.%c%s%c", identifier_quote_character, dbt->database->source_database, identifier_quote_character, identifier_quote_character, dbt->table, identifier_quote_character);
  struct M_ROW *mr = m_store_result_row(conn, query, m_critical, m_warning, "Error dumping schemas (%s.%s)", dbt->database->source_database, dbt->table);
  g_free(query);
  if (!mr->res)
  {
    m_store_result_row_free(mr);
    return;
  }
  g_string_set_size(statement, 0);

  /* There should never be more than one row */
  g_string_append(statement, mr->row[1]);
  update_definer(statement, replace_definer_str, skip_definer);

  g_string_append(statement, ";\n");
  if (!write_data(outfile, statement))
  {
    g_critical("Could not write schema for %s.%s", dbt->database->source_database, dbt->table);
    errors++;
  }
  m_store_result_row_free(mr);

  // Get current sequence position
  query = g_strdup_printf("SELECT next_not_cached_value FROM %c%s%c.%c%s%c", identifier_quote_character, dbt->database->source_database, identifier_quote_character, identifier_quote_character, dbt->table, identifier_quote_character);
  mr = m_store_result_row(conn, query, m_critical, m_warning, "Error dumping schemas (%s.%s)", dbt->database->source_database, dbt->table);
  g_free(query);

  g_string_set_size(statement, 0);
  /* There should never be more than one row */
  if (mr->row)
  {
    g_string_printf(statement, "DO SETVAL(%c%s%c, %s, 0);\n", identifier_quote_character, dbt->table, identifier_quote_character, mr->row[0]);
    if (!write_data(outfile, statement))
    {
      g_critical("Could not write schema for %s.%s", dbt->database->source_database, dbt->table);
      errors++;
    }
    m_close(0, outfile, filename, 1, dbt);
    // Table checksum should cover the basics, but doesn't checksum the current sequence position
    if (!dbt->checksum.skip_schema)
      get_checksum(conn, dbt->database, dbt->table, checksum_table_structure);
  }
  m_store_result_row_free(mr);
  g_string_free(statement, TRUE);
  return;
}

// Routines (Procedures, Functions and Packages) and Events

static void write_routines_definition_into_file(MYSQL *conn, struct database *database, int outfile)
{
  gchar    *query = NULL;
  guint     charcol = 0, collcol = 0;
  MYSQL_ROW row;
  GString  *statement = g_string_sized_new(statement_size);
  gchar   **splited_st = NULL;
  g_assert(nroutines > 0);
  struct M_ROW *mr = NULL;
  for (guint r = 0; r < nroutines; r++)
  {
    query = g_strdup_printf("SHOW %s STATUS WHERE %s Db %s = '%s'", routine_type[r], case_sensitive_prefix, case_sensitive_suffix, database->source_database_escaped);
    MYSQL_RES *result = m_store_result_critical(conn, query, "Error dumping %s from %s", routine_type[r], database->source_database);
    g_free(query);
    if (!result)
      return;
    determine_charset_and_coll_columns_from_show(result, &charcol, &collcol);

    while ((row = mysql_fetch_row(result)))
    {
      set_charset(statement, row[charcol], row[collcol]);
      // MariaDB 10 parses DROP PACKAGE only with SQL_MODE=ORACLE
      gboolean is_package = g_str_has_prefix(routine_type[r], "PACKAGE");
      if (is_package)
        set_object_variable(statement, "SQL_MODE", "ORACLE");
      g_string_append_printf(statement, "DROP %s IF EXISTS %c%s%c;\n", routine_type[r], identifier_quote_character, row[1], identifier_quote_character);
      if (is_package)
        restore_object_variable(statement, "SQL_MODE");
      if (!write_data(outfile, statement))
      {
        g_critical("Could not write %s data for %s.%s", routine_type[r], database->source_database,
            row[1]);
        errors++;
        mysql_free_result(result);
        return;
      }
      g_string_set_size(statement, 0);
      query = g_strdup_printf("SHOW CREATE %s %c%s%c.%c%s%c", routine_type[r], identifier_quote_character, database->source_database, identifier_quote_character, identifier_quote_character, row[1], identifier_quote_character);
      gboolean charset_changed = change_character_set_results(conn, "NULL");
      mr = m_store_result_single_row(conn, query, "Failed to execute SHOW CREATE %s %s.%s %s", routine_type[r], database->source_database, row[1], query);
      if (charset_changed)
        restore_character_set_results(conn);
      g_free(query);
      if (mr->row)
      {
        g_string_printf(statement, "%s", mr->row[2]);
        if (skip_definer && g_str_has_prefix(statement->str, "CREATE"))
        {
          remove_definer(statement);
        }
        splited_st = g_strsplit(statement->str, "\n", 0);
        g_string_set_size(statement, 0);
        set_object_variable(statement, "SQL_MODE", mr->row[1]);
        g_string_append(statement, g_strjoinv(" \n", splited_st));
        g_string_append(statement, ";\n");
        restore_object_variable(statement, "SQL_MODE");
        restore_charset(statement);
        if (!write_data(outfile, statement))
        {
          g_critical("Could not write %s data for %s.%s", routine_type[r], database->source_database, mr->row[1]);
          errors++;
          continue;
        }
      }
      m_store_result_row_free(mr);
      g_string_set_size(statement, 0);
    }

    mysql_free_result(result);
  }  // for (guint r= 0; r < nroutines; r++)

  if (!database->checksum.skip_routine)
  {
    // It reads SHOW CREATE too
    gboolean charset_changed = change_character_set_results(conn, "NULL");
    database->checksum.routine = get_checksum(conn, database, NULL, checksum_process_structure);
    if (charset_changed)
      restore_character_set_results(conn);
  }
}

static void write_events_definition_into_file(MYSQL *conn, struct database *database, int outfile)
{
  gchar    *query = NULL;
  guint     charcol = 0, collcol = 0;
  MYSQL_ROW row;
  GString  *statement = g_string_sized_new(statement_size);
  gchar   **splited_st = NULL;

  query = g_strdup_printf("SHOW EVENTS FROM %c%s%c", identifier_quote_character, database->source_database, identifier_quote_character);
  MYSQL_RES *result = m_store_result_critical(conn, query, "Error dumping events from %s", database->source_database);
  g_free(query);
  if (!result)
    return;
  determine_charset_and_coll_columns_from_show(result, &charcol, &collcol);
  while ((row = mysql_fetch_row(result)))
  {
    set_charset(statement, row[charcol], row[collcol]);
    g_string_append_printf(statement, "DROP EVENT IF EXISTS %c%s%c;\n", identifier_quote_character, row[1], identifier_quote_character);
    if (!write_data(outfile, statement))
    {
      g_critical("Could not write stored procedure data for %s.%s", database->source_database,
          row[1]);
      errors++;
      mysql_free_result(result);
      return;
    }
    gboolean      charset_changed = change_character_set_results(conn, "NULL");
    struct M_ROW *mr = m_store_result_row(conn, query = g_strdup_printf("SHOW CREATE EVENT %c%s%c.%c%s%c", identifier_quote_character, database->source_database, identifier_quote_character, identifier_quote_character, row[1], identifier_quote_character),
        m_critical, m_warning, "Failed to execute SHOW CREATE EVENT %s.%s", database->source_database, row[1]);
    if (charset_changed)
      restore_character_set_results(conn);
    g_free(query);
    // DROP EVENT IF EXISTS event_name
    if (mr->row)
    {
      g_string_printf(statement, "%s", mr->row[3]);
      if (skip_definer && g_str_has_prefix(statement->str, "CREATE"))
      {
        remove_definer(statement);
      }
      splited_st = g_strsplit(statement->str, "\n", 0);
      g_string_set_size(statement, 0);
      set_object_variable(statement, "SQL_MODE", mr->row[1]);
      set_object_variable(statement, "TIME_ZONE", mr->row[2]);
      g_string_append(statement, g_strjoinv(" \n", splited_st));
      g_string_append(statement, ";\n");
      restore_object_variable(statement, "TIME_ZONE");
      restore_object_variable(statement, "SQL_MODE");
      restore_charset(statement);
      if (!write_data(outfile, statement))
      {
        g_critical("Could not write event data for %s.%s", database->source_database, mr->row[1]);
        errors++;
        m_store_result_row_free(mr);
        return;
      }
    }
    m_store_result_row_free(mr);
    g_string_set_size(statement, 0);
  }
  mysql_free_result(result);
}

static int open_post_file(struct database *database, char *filename)
{
  int outfile = m_open(&filename, "w");

  if (!outfile)
  {
    g_critical("Error: DB: %s Could not create output file %s (%d)", database->source_database,
        filename, errno);
    errors++;
    return 0;
  }

  GString *statement = g_string_sized_new(statement_size);
  initialize_sql_statement(statement);
  if (!write_data(outfile, statement))
  {
    g_critical("Could not write %s", filename);
    errors++;
  }
  g_string_free(statement, TRUE);
  return outfile;
}

static void write_routines_into_file(MYSQL *conn, struct database *database, char *filename)
{
  int outfile = open_post_file(database, filename);
  if (!outfile)
    return;
  write_routines_definition_into_file(conn, database, outfile);
  m_close(0, outfile, filename, 1, NULL);
}

static void write_events_into_file(MYSQL *conn, struct database *database, char *filename)
{
  int outfile = open_post_file(database, filename);
  if (!outfile)
    return;
  write_events_definition_into_file(conn, database, outfile);
  if (!database->checksum.skip_event)
    database->checksum.event = get_checksum(conn, database, NULL, checksum_events_structure_from_database);
  m_close(0, outfile, filename, 1, NULL);
}

void free_schema_job(struct schema_job *sj)
{
  if (sj->filename)
  {
    g_free(sj->filename);
    sj->filename = NULL;
  }
  g_free(sj);
}

void free_view_job(struct view_job *vj)
{
  if (vj->tmp_table_filename)
    g_free(vj->tmp_table_filename);
  if (vj->view_filename)
    g_free(vj->view_filename);
  //  g_free(vj);
}

void free_create_tablespace_job(struct create_tablespace_job *ctj)
{
  if (ctj->filename)
    g_free(ctj->filename);
  //  g_free(cdj);
}

void free_database_job(struct database_job *dj)
{
  if (dj->filename)
    g_free(dj->filename);
  g_free(dj);
}

void free_table_checksum_job(struct table_checksum_job *tcj)
{
  if (tcj->filename)
    g_free(tcj->filename);
  g_free(tcj);
}

void do_JOB_CREATE_DATABASE(struct thread_data *td, struct job *job)
{
  struct database_job *dj = (struct database_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_object_job_event(G_LOG_LEVEL_MESSAGE, "dumping schema create",
        "dump_schema", "create_database_schema", "started",
        td->thread_id, masquerade_filename ? dj->database->database_name_in_filename : dj->database->source_database,
        NULL, dj->filename);
  }
  else
  {
    g_message("Thread %d: dumping schema create for %s%s%s", td->thread_id,
        identifier_quote_character_str, masquerade_filename ? dj->database->database_name_in_filename : dj->database->source_database, identifier_quote_character_str);
  }
  write_schema_definition_into_file(td->thrconn, dj->database, dj->filename);
  free_database_job(dj);
  g_free(job);
}

void do_JOB_CREATE_TABLESPACE(struct thread_data *td, struct job *job)
{
  struct create_tablespace_job *ctj = (struct create_tablespace_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_object_job_event(G_LOG_LEVEL_MESSAGE, "dumping create tablespace",
        "dump_tablespace", "write_tablespace", "started",
        td->thread_id, NULL, NULL, ctj->filename);
  }
  else
  {
    g_message("Thread %d: dumping create tablespace if any", td->thread_id);
  }
  write_tablespace_definition_into_file(td->thrconn, ctj->filename);
  free_create_tablespace_job(ctj);
  g_free(job);
}

void do_JOB_SCHEMA_ROUTINES(struct thread_data *td, struct job *job)
{
  struct database_job *tj = (struct database_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_object_job_event(G_LOG_LEVEL_MESSAGE, "dumping routines",
        "dump_routines", "create_routines", "started",
        td->thread_id, masquerade_filename ? tj->database->database_name_in_filename : tj->database->source_database,
        NULL, tj->filename);
  }
  else
  {
    g_message("Thread %d: dumping Stored Procedures and Functions for %s%s%s", td->thread_id,
        identifier_quote_character_str, masquerade_filename ? tj->database->database_name_in_filename : tj->database->source_database, identifier_quote_character_str);
  }
  write_routines_into_file(td->thrconn, tj->database, tj->filename);
  free_database_job(tj);
  g_free(job);
}

void do_JOB_SCHEMA_EVENTS(struct thread_data *td, struct job *job)
{
  struct database_job *tj = (struct database_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_object_job_event(G_LOG_LEVEL_MESSAGE, "dumping events",
        "dump_events", "create_events", "started",
        td->thread_id, masquerade_filename ? tj->database->database_name_in_filename : tj->database->source_database,
        NULL, tj->filename);
  }
  else
  {
    g_message("Thread %d: dumping Events for %s%s%s", td->thread_id,
        identifier_quote_character_str, masquerade_filename ? tj->database->database_name_in_filename : tj->database->source_database, identifier_quote_character_str);
  }
  write_events_into_file(td->thrconn, tj->database, tj->filename);
  free_database_job(tj);
  g_free(job);
}

void do_JOB_SCHEMA_TRIGGERS(struct thread_data *td, struct job *job)
{
  struct database_job *tj = (struct database_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_object_job_event(G_LOG_LEVEL_MESSAGE, "dumping database triggers",
        "dump_triggers", "create_triggers", "started",
        td->thread_id, masquerade_filename ? tj->database->database_name_in_filename : tj->database->source_database,
        NULL, tj->filename);
  }
  else
  {
    g_message("Thread %d: dumping triggers for %s%s%s", td->thread_id,
        identifier_quote_character_str, masquerade_filename ? tj->database->database_name_in_filename : tj->database->source_database, identifier_quote_character_str);
  }
  write_triggers_definition_into_file_from_database(td->thrconn, tj->database, tj->filename);
  free_database_job(tj);
  g_free(job);
}

void do_JOB_VIEW(struct thread_data *td, struct job *job)
{
  struct view_job *tj = (struct view_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_object_job_event(G_LOG_LEVEL_MESSAGE, "dumping view",
        "dump_view", "create_view", "started",
        td->thread_id,
        masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database,
        masquerade_filename ? tj->dbt->table_filename : tj->dbt->table,
        tj->view_filename);
  }
  else
  {
    g_message("Thread %d: dumping view for %s%s%s.%s%s%s", td->thread_id,
        identifier_quote_character_str, masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database, identifier_quote_character_str,
        identifier_quote_character_str, masquerade_filename ? tj->dbt->table_filename : tj->dbt->table, identifier_quote_character_str);
  }

  write_view_definition_into_file(td->thrconn, tj->dbt, tj->tmp_table_filename,
      tj->view_filename);
  g_free(job);
}

void do_JOB_SEQUENCE(struct thread_data *td, struct job *job)
{
  struct sequence_job *tj = (struct sequence_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_object_job_event(G_LOG_LEVEL_MESSAGE, "dumping sequence",
        "dump_sequence", "create_sequence", "started",
        td->thread_id,
        masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database,
        masquerade_filename ? tj->dbt->table_filename : tj->dbt->table,
        tj->filename);
  }
  else
  {
    g_message("Thread %d dumping sequence for %s%s%s.%s%s%s", td->thread_id,
        identifier_quote_character_str, masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database, identifier_quote_character_str,
        identifier_quote_character_str, masquerade_filename ? tj->dbt->table_filename : tj->dbt->table, identifier_quote_character_str);
  }
  write_sequence_definition_into_file(td->thrconn, tj->dbt, tj->filename);
  //  free_sequence_job(sj);
  g_free(job);
}

void do_JOB_SCHEMA(struct thread_data *td, struct job *job)
{
  struct schema_job *tj = (struct schema_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_object_job_event(G_LOG_LEVEL_MESSAGE, "dumping schema",
        "dump_schema", "create_table_schema", "started",
        td->thread_id,
        masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database,
        masquerade_filename ? tj->dbt->table_filename : tj->dbt->table,
        tj->filename);
  }
  else
  {
    g_message("Thread %d: dumping schema for %s%s%s.%s%s%s", td->thread_id,
        identifier_quote_character_str, masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database, identifier_quote_character_str,
        identifier_quote_character_str, masquerade_filename ? tj->dbt->table_filename : tj->dbt->table, identifier_quote_character_str);
  }
  write_table_definition_into_file(td->thrconn, tj->dbt, tj->filename);
  free_schema_job(tj);
  g_free(job);
}

void do_JOB_TRIGGERS(struct thread_data *td, struct job *job)
{
  struct schema_job *tj = (struct schema_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_object_job_event(G_LOG_LEVEL_MESSAGE, "dumping table triggers",
        "dump_triggers", "create_triggers", "started",
        td->thread_id,
        masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database,
        masquerade_filename ? tj->dbt->table_filename : tj->dbt->table,
        tj->filename);
  }
  else
  {
    g_message("Thread %d: dumping triggers for %s%s%s.%s%s%s", td->thread_id,
        identifier_quote_character_str, masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database, identifier_quote_character_str,
        identifier_quote_character_str, masquerade_filename ? tj->dbt->table_filename : tj->dbt->table, identifier_quote_character_str);
  }
  write_triggers_definition_into_file_from_dbt(td->thrconn, tj->dbt, tj->filename);
  free_schema_job(tj);
  g_free(job);
}

void do_JOB_CHECKSUM(struct thread_data *td, struct job *job)
{
  struct table_checksum_job *tj = (struct table_checksum_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_object_job_event(G_LOG_LEVEL_MESSAGE, "dumping checksum",
        "checksum_check", "checksum", "started",
        td->thread_id,
        masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database,
        masquerade_filename ? tj->dbt->table_filename : tj->dbt->table,
        tj->filename);
  }
  else
  {
    g_message("Thread %d: dumping checksum for %s%s%s.%s%s%s", td->thread_id,
        identifier_quote_character_str, masquerade_filename ? tj->dbt->database->database_name_in_filename : tj->dbt->database->source_database, identifier_quote_character_str,
        identifier_quote_character_str, masquerade_filename ? tj->dbt->table_filename : tj->dbt->table, identifier_quote_character_str);
  }
  tj->dbt->checksum.data = get_checksum(td->thrconn, tj->dbt->database, tj->dbt->table, checksum_table);

  free_table_checksum_job(tj);
  g_free(job);
}
