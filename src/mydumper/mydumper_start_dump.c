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
#include <mysql.h>
#include <sys/statvfs.h>

#include "mydumper/mydumper_start_dump.h"

#include "mydumper/mydumper.h"
#include "mydumper/mydumper_chunks.h"
#include "mydumper/mydumper_common.h"
#include "mydumper/mydumper_create_jobs.h"
#include "mydumper/mydumper_daemon_thread.h"
#include "mydumper/mydumper_database.h"
#include "mydumper/mydumper_exec_command.h"
#include "mydumper/mydumper_file_handler.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_jobs.h"
#include "mydumper/mydumper_masquerade.h"
#include "mydumper/mydumper_pmm.h"
#include "mydumper/mydumper_stream.h"
#include "mydumper/mydumper_table.h"
#include "mydumper/mydumper_working_thread.h"
#include "mydumper/mydumper_write.h"
#include "signal_prompt.h"
#include "logging.h"

/* Program options */
gchar   *tidb_snapshot = NULL;
int      long_query = 60;
int      long_query_retries = 0;
int      long_query_retry_interval = 60;
int      killqueries = 0;
gboolean skip_ddl_locks = FALSE;
gboolean skip_set_statements = FALSE;
gboolean no_backup_locks = FALSE;
gboolean dump_tablespaces = FALSE;
guint    updated_since = 0;
gchar   *exec_command = NULL;

// Shared variables
GList      *no_updated_tables = NULL;
int         need_dummy_read = 0;
int         need_dummy_toku_read = 0;
GList      *table_schemas = NULL;
GList      *trigger_schemas = NULL;
GList      *view_schemas = NULL;
GList      *schema_post = NULL;
gboolean    it_is_a_consistent_backup = FALSE;
gboolean    non_transactional_tables_unlocked = FALSE;
GHashTable *all_dbts = NULL;
char *(*identifier_quote_character_protect)(char *r);
// struct configuration_per_table conf_per_table = {NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL};
GHashTable *conf_per_table = NULL;
gboolean    replica_stopped = FALSE;
gboolean    merge_dumpdir = FALSE;
gboolean    clear_dumpdir = FALSE;
gboolean    dirty_dumpdir = FALSE;
gchar      *initial_source_log = NULL;
gchar      *initial_source_pos = NULL;
gchar      *initial_source_gtid = NULL;

/* Without --replica-data the replica status is read inside the global lock
 * without stopping the SQL thread: it matches the backup only if that lock
 * blocks the replica commits (#2296). */
const gchar                    *replica_status_lock = NULL;
enum replica_status_consistency replica_status_consistency = REPLICA_STATUS_NOT_CONSISTENT;

// Program options used only on this file
extern gboolean show_config;
extern guint    ftwrl_max_wait_time;
extern guint    ftwrl_timeout_retries;
extern char   **ignore_engines;

// static variables
static guint      pause_at = 0;
static guint      resume_at = 0;
static gchar    **db_items = NULL;
static GRecMutex *ready_table_dump_mutex = NULL;
static gint       ftwrl_completed = FALSE;
static GMutex     ftwrl_mutex;
static GCond      ftwrl_cond;
static void (*acquire_ddl_lock_function)(MYSQL *) = NULL;
static void (*release_ddl_lock_function)(MYSQL *) = NULL;
// With --sync-thread-lock-mode LOCK_ALL the DDL lock is taken when the user
// may, as LOCK_ALL is what RDS and Aurora use and they may not grant it
static gboolean ddl_lock_optional = FALSE;

static void (*acquire_global_write_lock_function)(MYSQL *) = NULL;
static void (*release_global_write_lock_function)(MYSQL *) = NULL;
static void initialize_start_dump()
{
  all_dbts = g_hash_table_new(g_str_hash, g_str_equal);
  initialize_table();
  initialize_working_thread();
  initilize_checksum();
  //	initialize_conf_per_table(&conf_per_table);
  conf_per_table = g_hash_table_new(g_str_hash, g_str_equal);
  // until we have an unique option on lock types we need to ensure this
  if (sync_thread_lock_mode == NO_LOCK || sync_thread_lock_mode == SAFE_NO_LOCK)
    trx_tables = TRUE;

  // clarify binlog coordinates with --trx-tables
  if (trx_tables)
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_WARNING,
          "MESSAGE", "Using --trx-tables options, binlog coordinates will not be accurate if you are writing to non transactional tables.",
          "EVENT", "consistency_mode",
          "PHASE", "startup",
          "STATUS", "warning",
          "MODE", "trx_tables",
          "FATAL", "false",
          "RETRYABLE", "false",
          NULL);
    }
    else
    {
      g_warning(
          "Using --trx-tables options, binlog coordinates will not be "
          "accurate if you are writing to non transactional tables.");
    }
  }

  if (source_db)
  {
    db_items = g_strsplit(source_db, ",", 0);
  }
}

void set_disk_limits(guint p_at, guint r_at)
{
  pause_at = p_at;
  resume_at = r_at;
}

static gboolean is_disk_space_ok(guint val)
{
  struct statvfs buffer;
  int            ret = statvfs(output_directory, &buffer);
  if (!ret)
  {
    const double available = (double)(buffer.f_bfree * buffer.f_frsize) / 1024 / 1024;
    return available > val;
  }
  else
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_WARNING,
          "MESSAGE", "Disk space check failed",
          "EVENT", "disk_space_check",
          "PHASE", "startup",
          "STATUS", "failed",
          "FATAL", "false",
          "RETRYABLE", "true",
          NULL);
    }
    else
    {
      g_warning("Disk space check failed");
    }
  }
  return TRUE;
}

/* Workers plus the threads for non-transactional tables, that run in parallel. */
static guint dump_pause_slots()
{
  return num_threads + num_non_transactional_threads;
}

static void *monitor_disk_space_thread(void *queue)
{
  (void)queue;
  guint    i = 0;
  guint    slots = dump_pause_slots();
  GMutex **_pause_mutex_per_thread = g_new(GMutex *, slots);
  for (i = 0; i < slots; i++)
  {
    _pause_mutex_per_thread[i] = g_mutex_new();
  }

  gboolean previous_state = TRUE, current_state = TRUE;

  while (disk_limits != NULL)
  {
    current_state = previous_state ? is_disk_space_ok(pause_at) : is_disk_space_ok(resume_at);
    if (previous_state != current_state)
    {
      if (!current_state)
      {
        if (machine_log_json_enabled())
        {
          gchar *pause_text = g_strdup_printf("%d", pause_at);
          gchar *resume_text = g_strdup_printf("%d", resume_at);
          machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_WARNING,
              "MESSAGE", "Pausing backup due to low disk space",
              "EVENT", "disk_space_pause",
              "PHASE", "dump_data",
              "STATUS", "started",
              "PAUSE_AT_MB", pause_text,
              "RESUME_AT_MB", resume_text,
              NULL);
          g_free(pause_text);
          g_free(resume_text);
        }
        else
        {
          g_warning("Pausing backup disk space lower than %dMB. You need to free up to %dMB to resume", pause_at, resume_at);
        }
        for (i = 0; i < slots; i++)
        {
          g_mutex_lock(_pause_mutex_per_thread[i]);
          g_async_queue_push(queue, _pause_mutex_per_thread[i]);
        }
      }
      else
      {
        if (machine_log_json_enabled())
        {
          machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_WARNING,
              "MESSAGE", "Resuming backup",
              "EVENT", "disk_space_pause",
              "PHASE", "dump_data",
              "STATUS", "finished",
              NULL);
        }
        else
        {
          g_warning("Resuming backup");
        }
        // Slots of threads that were not running are still queued
        while (g_async_queue_try_pop(queue) != NULL)
          ;
        for (i = 0; i < slots; i++)
        {
          g_mutex_unlock(_pause_mutex_per_thread[i]);
        }
      }
      previous_state = current_state;
    }
    sleep(10);
  }
  return NULL;
}

// | Id  | User            | Host             | db   | Command | Time   | State                  | Info                  | Time_ms   | Rows_sent | Rows_examined |
static void determine_columns_on_show_processlist(MYSQL_FIELD *fields, guint num_fields, int *id_col, int *user_col, int *command_col, int *time_col, int *info_col)
{
  /* Just in case PROCESSLIST output column order changes */
  guint i;
  for (i = 0; i < num_fields; i++)
  {
    if (id_col && !strcasecmp(fields[i].name, "Id"))
      *id_col = i;
    else if (user_col && !strcasecmp(fields[i].name, "User"))
      *user_col = i;
    else if (command_col && !strcasecmp(fields[i].name, "Command"))
      *command_col = i;
    else if (time_col && !strcasecmp(fields[i].name, "Time"))
      *time_col = i;
    else if (info_col && !strcasecmp(fields[i].name, "Info"))
      *info_col = i;
  }
  if ((id_col && *id_col < 0) ||
      (command_col && *command_col < 0) ||
      (time_col && *time_col < 0))
  {
    m_critical("Error obtaining information from processlist");
  }
}

static MYSQL *create_connection()
{
  MYSQL *conn;
  conn = mysql_init(NULL);

  m_connect(conn);  //, db_items!=NULL?db_items[0]:db);

  execute_gstring(conn, set_session);
  return conn;
}

static void wait_for_ftwrl_completion(void)
{
  gint64 deadline = g_get_monotonic_time() + G_TIME_SPAN_SECOND;
  g_mutex_lock(&ftwrl_mutex);
  /* Recheck after each wakeup, including when completion preceded the wait. */
  while (!g_atomic_int_get(&ftwrl_completed))
  {
    if (!g_cond_wait_until(&ftwrl_cond, &ftwrl_mutex, deadline))
      break;
  }
  g_mutex_unlock(&ftwrl_mutex);
}

void *monitor_ftwrl_thread(void *thread_id)
{
  MYSQL     *conn = NULL;
  MYSQL_RES *res = NULL;
  gboolean   ftwrl_found_in_processlist = FALSE;
  gchar     *query = NULL;
  while (!g_atomic_int_get(&ftwrl_completed))
  {
    if (ftwrl_found_in_processlist == TRUE)
    {
      for (guint waited = 0; waited < ftwrl_max_wait_time && !shutdown_triggered && !g_atomic_int_get(&ftwrl_completed); waited++)
        wait_for_ftwrl_completion();
    }
    else
    {
      wait_for_ftwrl_completion();
    }
    if (g_atomic_int_get(&ftwrl_completed))
      break;
    if (!conn)
    {
      conn = mysql_init(NULL);
      if (!conn)
        break;
      if (!m_connect_with_timeout(conn, 1))
      {
        m_warning("Could not connect FTWRL monitor: %s; retrying", mysql_error(conn));
        mysql_close(conn);
        conn = NULL;
        ftwrl_found_in_processlist = FALSE;
        continue;
      }
    }
    if (g_atomic_int_get(&ftwrl_completed))
      break;
    res = mysql_query(conn, "SHOW PROCESSLIST") ? NULL : mysql_store_result(conn);
    if (!res)
    {
      m_warning("Could not check PROCESSLIST: %s; reconnecting FTWRL monitor", mysql_error(conn));
      mysql_close(conn);
      conn = NULL;
      ftwrl_found_in_processlist = FALSE;
      continue;
    }
    else
    {
      MYSQL_ROW row;

      /* Just in case PROCESSLIST output column order changes */
      int id_col = -1, info_col = -1;
      determine_columns_on_show_processlist(mysql_fetch_fields(res), mysql_num_fields(res), &id_col, NULL, NULL, NULL, &info_col);
      while ((row = mysql_fetch_row(res)))
      {
        if (id_col >= 0 && info_col >= 0 && row[id_col] && row[info_col] &&
            atol(row[id_col]) == *((guint *)(thread_id)))
        {
          if (!strcasecmp(FLUSH_TABLES_WITH_READ_LOCK, row[info_col]) || !strcasecmp(FLUSH_NO_WRITE_TO_BINLOG_TABLES, row[info_col]))
          {
            if (!g_atomic_int_get(&ftwrl_completed) && (shutdown_triggered || ftwrl_found_in_processlist == TRUE))
            {
              m_query_warning(conn, query = g_strdup_printf("KILL QUERY %lu", atol(row[id_col])), "Could not KILL slow query", NULL);
              g_free(query);
              ftwrl_found_in_processlist = FALSE;
            }
            else
            {
              ftwrl_found_in_processlist = TRUE;
            }
          }
          //            g_message("%s found. KILL %d",row[info_col], id_col);
        }
      }
    }
    mysql_free_result(res);
  }
  if (conn)
    mysql_close(conn);
  return NULL;
}

/* Ctrl+c handling, see signal_prompt.h. */
static gboolean dump_can_ask()
{
  return !daemon_mode;
}

static void dump_cancelled()
{
  g_message("Shutting down gracefully");
  if (daemon_mode)
    daemon_shutdown();
}

static struct signal_prompt dump_signal_prompt = {
    .name = "backup",
    .event_prefix = "dump",
    .timestamp = TRUE,
    .shutdown_triggered = &shutdown_triggered,
    .can_ask = dump_can_ask,
    .pause_slots = dump_pause_slots,
    .on_cancel = dump_cancelled,
};

/* conf is NULL in daemon mode, where the question is never asked. */
void add_dump_signal_sources(struct configuration *conf)
{
  dump_signal_prompt.pause_resume = conf ? &conf->pause_resume : NULL;
  signal_prompt_add(&dump_signal_prompt);
}

/* Pops from queue but gives up when a shutdown is requested, so the main thread
   can release the locks instead of waiting for workers that were cancelled. */
static gboolean pop_or_cancel(GAsyncQueue *queue)
{
  while (!shutdown_triggered)
  {
    if (g_async_queue_timeout_pop(queue, 500000) != NULL)
      return TRUE;
  }
  return FALSE;
}

static void m_start_replica(MYSQL *conn);

/* Called while the locks may be held and the workers can not be trusted to
   finish: release everything, mark the dump as failed and leave metadata.partial
   as it is. */
static void cancel_dump(MYSQL *conn, MYSQL *second_conn)
{
  g_warning("Dump cancelled by signal; releasing locks. The dump is incomplete");
  if (release_global_write_lock_function)
    release_global_write_lock_function(conn);
  if (release_ddl_lock_function != NULL)
    release_ddl_lock_function(second_conn);
  if (is_mysql_like() && replica_stopped)
    m_start_replica(conn);
  execute_gstring(conn, set_global_back);
  if (second_conn != conn)
    mysql_close(second_conn);
  mysql_close(conn);
  exit(EXIT_FAILURE);
}

static void *signal_thread(void *data)
{
  add_dump_signal_sources((struct configuration *)data);
  ((struct configuration *)data)->loop = g_main_loop_new(NULL, TRUE);
  g_main_loop_run(((struct configuration *)data)->loop);
  g_message("Ending signal thread");
  return NULL;
}

static void initialize_sql_mode(GHashTable *set_session_hash)
{
  GString *str = g_string_new(sql_mode);
  g_string_replace(str, "ORACLE", "", 0);
  g_string_replace(str, ",,", ",", 0);
  set_session_hash_insert(set_session_hash, "SQL_MODE",
      g_string_free(str, FALSE));
}

static GHashTable *mydumper_initialize_hash_of_session_variables()
{
  GHashTable *set_session_hash = initialize_hash_of_session_variables();
  set_session_hash_insert(set_session_hash, "information_schema_stats_expiry", g_strdup("0 /*!80003"));
  return set_session_hash;
}

static void detect_quote_character(MYSQL *conn)
{
  // Without SET statements, or with SQL_MODE in --ignore-set, the session does
  // not have the SQL_MODE of the backup
  gboolean   sql_mode_not_set = skip_set_statements || is_in_ignore_set_list("SQL_MODE");
  MYSQL_RES *res = m_store_result(conn, "SELECT FIND_IN_SET('ANSI', @@SQL_MODE) OR FIND_IN_SET('ANSI_QUOTES', @@SQL_MODE)",
      sql_mode_not_set ? m_message : m_warning, "We were not able to determine ANSI mode", NULL);
  if (!res)
  {
    // That SQL_MODE of the backup decides the quote character
    gboolean ansi = FALSE;
    if (sql_mode_not_set && sql_mode)
    {
      gchar **modes = g_strsplit_set(sql_mode, "', ", -1);
      for (gchar **mode = modes; *mode; mode++)
        if (!g_ascii_strcasecmp(*mode, "ANSI") || !g_ascii_strcasecmp(*mode, "ANSI_QUOTES"))
          ansi = TRUE;
      g_strfreev(modes);
    }
    if (ansi)
    {
      identifier_quote_character = DOUBLE_QUOTE;
      identifier_quote_character_str = "\"";
      fields_enclosed_by = "'";
      identifier_quote_character_protect = &double_quoute_protect;
    }
    else
    {
      identifier_quote_character = BACKTICK;
      identifier_quote_character_str = "`";
      fields_enclosed_by = "\"";
      identifier_quote_character_protect = &backtick_protect;
    }
    return;
  }

  MYSQL_ROW row = mysql_fetch_row(res);
  if (row && !strcmp(row[0], "0"))
  {
    identifier_quote_character = BACKTICK;
    identifier_quote_character_str = "`";
    fields_enclosed_by = "\"";
    identifier_quote_character_protect = &backtick_protect;
  }
  else
  {
    identifier_quote_character = DOUBLE_QUOTE;
    identifier_quote_character_str = "\"";
    fields_enclosed_by = "'";
    identifier_quote_character_protect = &double_quoute_protect;
  }
  mysql_free_result(res);
}

static void detect_sql_mode(MYSQL *conn)
{
  struct M_ROW *mr = m_store_result_single_row(conn, "SELECT @@SQL_MODE", "Error getting SQL_MODE", NULL);

  if (!mr->res || !mr->row)
  {
    m_store_result_row_free(mr);
    return;
  }

  GString *str = g_string_new(NULL);

  if (!g_strstr_len(mr->row[0], -1, "NO_AUTO_VALUE_ON_ZERO"))
    g_string_printf(str, "'NO_AUTO_VALUE_ON_ZERO,%s'", mr->row[0]);
  else
    g_string_printf(str, "'%s'", mr->row[0]);
  g_string_replace(str, "NO_BACKSLASH_ESCAPES", "", 0);
  g_string_replace(str, ",,", ",", 0);

  /*
    The below 4 will be returned back if there is ORACLE in SQL_MODE. We can
    not remove ORACLE from dump files because restoring PACKAGE requires it. But we
    may remove ORACLE from mydumper session because SHOW CREATE PACKAGE works
    without ORACLE (see initialize_sql_mode()).
    The dump must retain all table options, so we cut out NO_TABLE_OPTIONS here:
    it doesn't play any role in dump files, but we are interested it doesn't
    appear in mydumpmer session.
  */
  g_string_replace(str, "PIPES_AS_CONCAT", "", 0);
  g_string_replace(str, ",,", ",", 0);
  g_string_replace(str, "NO_KEY_OPTIONS", "", 0);
  g_string_replace(str, ",,", ",", 0);
  g_string_replace(str, "NO_TABLE_OPTIONS", "", 0);
  g_string_replace(str, ",,", ",", 0);
  g_string_replace(str, "NO_FIELD_OPTIONS", "", 0);
  g_string_replace(str, ",,", ",", 0);
  g_string_replace(str, "STRICT_TRANS_TABLES", "", 0);
  g_string_replace(str, ",,", ",", 0);

  /*
    A table can have dates like 2020-00-00, stored with another SQL_MODE. With
    NO_ZERO_IN_DATE and without strict mode the restore replaces them with
    0000-00-00. TRADITIONAL sets both modes again; the other modes it includes
    are listed with it.
  */
  g_string_replace(str, "NO_ZERO_IN_DATE", "", 0);
  g_string_replace(str, ",,", ",", 0);
  g_string_replace(str, "NO_ZERO_DATE", "", 0);
  g_string_replace(str, ",,", ",", 0);
  g_string_replace(str, "TRADITIONAL", "", 0);
  g_string_replace(str, ",,", ",", 0);
  sql_mode = g_string_free(str, FALSE);
  g_assert(sql_mode);
  m_store_result_row_free(mr);
}

/*
 * CHARACTER_SET_RESULTS follows the SET NAMES of the connection, whatever the
 * config file has: mydumper writes values that it read in the WHERE of its next
 * statements. NULL sends the same bytes as binary and keeps the character set
 * of the columns in the metadata, so --hex-blob can tell TEXT from BLOB.
 */
static void initialize_character_set_results(GHashTable *set_session_hash)
{
  gboolean binary = !g_ascii_strcasecmp(set_names_in_conn_by_default, BINARY_CHARSET);
  set_session_hash_insert(set_session_hash, "CHARACTER_SET_RESULTS",
      g_strdup(binary ? "NULL" : set_names_in_conn_by_default));
}

static MYSQL *create_main_connection()
{
  MYSQL *conn;
  conn = mysql_init(NULL);
  m_connect(conn);

  set_session = g_string_new(NULL);
  set_global = g_string_new(NULL);
  set_global_back = g_string_new(NULL);
  server_detect(conn);
  if (key_file)
    load_options_for_product_from_key_file(key_file, MYDUMPER, get_major(), get_secondary(), get_revision());
  // The section of the product can set default-character-set
  g_free(set_names_statement);
  set_names_statement = set_names_statement_template(set_names_in_conn_by_default);
  execute_set_names(conn, set_names_in_conn_by_default);
  g_message_connection_details_once(conn);
  GHashTable *set_session_hash = mydumper_initialize_hash_of_session_variables();
  GHashTable *set_global_hash = g_hash_table_new(g_str_hash, g_str_equal);
  if (key_file != NULL)
  {
    load_hash_of_all_variables_perproduct_from_key_file(key_file, set_global_hash, "mydumper_global_variables");
    load_hash_of_all_variables_perproduct_from_key_file(key_file, set_session_hash, "mydumper_session_variables");
    load_per_table_info_from_key_file(key_file, conf_per_table, &init_function_pointer);
  }
  sql_mode = g_strdup(g_hash_table_lookup(set_session_hash, "SQL_MODE"));
  if (!sql_mode)
  {
    detect_sql_mode(conn);
    initialize_sql_mode(set_session_hash);
  }
  initialize_character_set_results(set_session_hash);
  // After sql_mode is taken: an ignored SQL_MODE is still the one of the backup
  remove_ignore_set_session_from_hash(set_session_hash);
  refresh_set_session_from_hash(set_session, set_session_hash);
  refresh_set_global_from_hash(set_global, set_global_back, set_global_hash);
  // --skip-set-statements: servers without the variables of MySQL, like
  // ClickHouse. SQL_MODE is still written in the backup
  if (skip_set_statements)
  {
    g_string_set_size(set_session, 0);
    g_string_set_size(set_global, 0);
    g_string_set_size(set_global_back, 0);
  }
  else
    character_set_results = g_strdup(g_hash_table_lookup(set_session_hash, "CHARACTER_SET_RESULTS"));
  // Without CHARACTER_SET_RESULTS the rows are in the one of SET NAMES
  if (!load_data_character_set)
    load_data_character_set = g_strdup(character_set_results ? BINARY_CHARSET : set_names_in_conn_by_default);
  free_hash_table(set_session_hash);
  g_hash_table_unref(set_session_hash);
  execute_gstring(conn, set_session);
  execute_gstring(conn, set_global);
  detect_quote_character(conn);
  // After the session variables: the bare names of --header-set are read here
  resolve_header_set(conn);
  initialize_headers();
  initialize_write();

  if (show_config)
    print_defaults_arguments();

  switch (get_product())
  {
    case SERVER_TYPE_MYSQL:
    case SERVER_TYPE_MARIADB:
    case SERVER_TYPE_PERCONA:
    case SERVER_TYPE_DOLT:
    case SERVER_TYPE_RDS:
    case SERVER_TYPE_UNKNOWN:
      set_transaction_isolation_level_repeatable_read(conn);
      break;
    case SERVER_TYPE_TIDB:
      data_checksums = FALSE;
      break;
  }

  g_message("Connected to %s %d.%d.%d", get_product_name(), get_major(), get_secondary(), get_revision());

  return conn;
}

static void get_not_updated(MYSQL *conn, FILE *file)
{
  MYSQL_ROW row;

  gchar *query =
      g_strdup_printf(
          "SELECT CONCAT(TABLE_SCHEMA,'.',TABLE_NAME) FROM "
          "information_schema.TABLES WHERE TABLE_TYPE = 'BASE "
          "TABLE' AND UPDATE_TIME < NOW() - INTERVAL %d DAY",
          updated_since);
  MYSQL_RES *res = m_store_result(conn, query, m_warning, "Updated since query failed", NULL);
  g_free(query);

  if (!res)
    return;

  while ((row = mysql_fetch_row(res)))
  {
    no_updated_tables = g_list_prepend(no_updated_tables, row[0]);
    fprintf(file, "%s\n", row[0]);
  }
  mysql_free_result(res);
  no_updated_tables = g_list_reverse(no_updated_tables);
  fflush(file);
}

static void long_query_wait(MYSQL *conn)
{
  char *p3 = NULL;
  while (TRUE)
  {
    int        long_query_count = 0;
    MYSQL_RES *res = m_store_result(conn, "SHOW PROCESSLIST", m_warning, "Could not check PROCESSLIST, no long query guard enabled");
    if (!res)
    {
      break;
    }
    else
    {
      MYSQL_ROW row;

      /* Just in case PROCESSLIST output column order changes */
      int tcol = -1, ccol = -1, icol = -1, ucol = -1;
      determine_columns_on_show_processlist(mysql_fetch_fields(res), mysql_num_fields(res), &icol, &ucol, &ccol, &tcol, NULL);
      while ((row = mysql_fetch_row(res)))
      {
        if (row[ccol] && strcmp(row[ccol], "Query"))
          continue;
        if (row[ucol] && !strcmp(row[ucol], "system user"))
          continue;
        if (row[tcol] && atoi(row[tcol]) > long_query)
        {
          if (killqueries)
          {
            if (m_query_warning(conn, p3 = g_strdup_printf("KILL %lu", atol(row[icol])), "Could not KILL slow query", NULL))
            {
              long_query_count++;
            }
            else
            {
              g_warning("Killed a query that was running for %ss", row[tcol]);
            }
            g_free(p3);
          }
          else
          {
            long_query_count++;
          }
        }
      }
      mysql_free_result(res);
      if (long_query_count == 0)
        break;
      else
      {
        if (long_query_retries == 0)
        {
          m_critical(
              "There are queries in PROCESSLIST running longer than "
              "%us, aborting dump,\n\t"
              "use --long-query-guard to change the guard value, kill "
              "queries (--kill-long-queries) or use \n\tdifferent "
              "server for dump",
              long_query);
        }
        long_query_retries--;
        dump_summary_note_retry();
        g_warning(
            "There are queries in PROCESSLIST running longer than "
            "%us, retrying in %u seconds (%u left).",
            long_query, long_query_retry_interval, long_query_retries);
        sleep(long_query_retry_interval);
      }
    }
  }
}

static void send_backup_stage_on_block_commit(MYSQL *conn)
{
  m_query_verbose(conn, "BACKUP STAGE BLOCK_COMMIT", m_critical, "Couldn't acquire BACKUP STAGE BLOCK_COMMIT", NULL);
}

// Called when an optional DDL lock could not be acquired. The failed query
// was logged with m_message, which does not make the dump fail
static void ddl_lock_not_acquired(MYSQL *conn)
{
  g_warning(
      "Continuing without the DDL lock (%s): a DDL statement on a table during the dump can block the dump, "
      "the DDL and every query on the table until mydumper is stopped. Use --skip-ddl-locks to not try",
      mysql_error(conn));
  release_ddl_lock_function = NULL;
}

static void send_mariadb_backup_locks(MYSQL *conn)
{
  void (*log_fun)(const char *, ...) = ddl_lock_optional ? m_message : m_critical;
  if (m_query_verbose(conn, "BACKUP STAGE START", log_fun, "Couldn't acquire BACKUP STAGE START", NULL) ||
      m_query_verbose(conn, "BACKUP STAGE BLOCK_DDL", log_fun, "Couldn't acquire BACKUP STAGE BLOCK_DDL", NULL))
    ddl_lock_not_acquired(conn);
}

static void send_percona57_lock_tables_for_backup(MYSQL *conn)
{
  if (m_query_verbose(conn, "LOCK TABLES FOR BACKUP", ddl_lock_optional ? m_message : m_critical,
          "Couldn't acquire LOCK TABLES FOR BACKUP, snapshots will not be consistent", NULL))
    ddl_lock_not_acquired(conn);
}

static void send_percona57_lock_binlog_for_backup(MYSQL *conn)
{
  m_query_verbose(conn, "LOCK BINLOG FOR BACKUP", m_critical, "Couldn't acquire LOCK BINLOG FOR BACKUP, snapshots will not be consistent", NULL);
}

static void send_ddl_lock_instance_backup(MYSQL *conn)
{
  if (m_query_verbose(conn, "LOCK INSTANCE FOR BACKUP", ddl_lock_optional ? m_message : m_critical,
          "Couldn't acquire LOCK INSTANCE FOR BACKUP", NULL))
    ddl_lock_not_acquired(conn);
}

static void send_unlock_tables(MYSQL *conn)
{
  m_query_verbose(conn, "UNLOCK TABLES", m_warning, "Failed to UNLOCK TABLES", NULL);
}

static void send_unlock_binlogs(MYSQL *conn)
{
  m_query_verbose(conn, "UNLOCK BINLOG", m_warning, "Failed to UNLOCK BINLOG", NULL);
}

static void send_ddl_unlock_instance_backup(MYSQL *conn)
{
  m_query_verbose(conn, "UNLOCK INSTANCE", m_warning, "Failed to UNLOCK INSTANCE", NULL);
}

static void send_backup_stage_end(MYSQL *conn)
{
  m_query_verbose(conn, "BACKUP STAGE END", m_warning, "Failed to BACKUP STAGE END", NULL);
}

static void send_flush_table_with_read_lock(MYSQL *conn)
{
  guint id = mysql_thread_id(conn);
  g_atomic_int_set(&ftwrl_completed, FALSE);
  GThread *monitor = m_thread_new("mon_ftwrl", monitor_ftwrl_thread, &id, "FTWRL monitor thread could not be created");

  guint i = 0;
try_FLUSH_NO_WRITE_TO_BINLOG_TABLES:
  i++;
  if (shutdown_triggered)
    goto ftwrl_done;
  if ((m_query_verbose(conn, FLUSH_NO_WRITE_TO_BINLOG_TABLES, m_warning, "Flush tables failed, we are continuing anyways")) &&
      (ftwrl_timeout_retries == 0 || (i < ftwrl_timeout_retries)))
    goto try_FLUSH_NO_WRITE_TO_BINLOG_TABLES;

  if (shutdown_triggered)
    goto ftwrl_done;
  if (m_query_verbose(conn, FLUSH_TABLES_WITH_READ_LOCK, m_warning, "Couldn't acquire global lock"))
  {
    if (!shutdown_triggered)
      m_critical("Couldn't acquire global lock, snapshots will not be consistent");
  }

ftwrl_done:
  g_mutex_lock(&ftwrl_mutex);
  g_atomic_int_set(&ftwrl_completed, TRUE);
  g_cond_signal(&ftwrl_cond);
  g_mutex_unlock(&ftwrl_mutex);
  /* Monitor I/O is timed out; join prevents a late KILL from racing with cleanup. */
  g_thread_join(monitor);
}

static void initialize_tidb_snapshot(MYSQL *conn)
{
  if (!tidb_snapshot)
  {
    // Generate a @@tidb_snapshot to use for the worker threads since
    // the tidb-snapshot argument was not specified when starting mydumper
    struct M_ROW *mr = m_store_result_row(conn, show_binary_log_status, m_critical, m_warning, "Couldn't generate @@tidb_snapshot");
    tidb_snapshot = g_strdup(mr->row[1]);
    m_store_result_row_free(mr);
  }
  // Need to set the @@tidb_snapshot for the master thread
  set_tidb_snapshot(conn);
  g_message("Set to tidb_snapshot '%s'", tidb_snapshot);
}

static void determine_best_ddl_locking_functions(MYSQL **conn)
{
  switch (get_product())
  {
    case SERVER_TYPE_PERCONA:

      if (get_major() >= 8)
      {
        acquire_ddl_lock_function = &send_ddl_lock_instance_backup;
        release_ddl_lock_function = &send_ddl_unlock_instance_backup;
      }
      else if (get_major() == 5)
      {
        if (get_secondary() == 7)
        {
          if (!no_backup_locks && !skip_ddl_locks)
          {
            acquire_ddl_lock_function = &send_percona57_lock_tables_for_backup;
            release_ddl_lock_function = &send_unlock_tables;
          }

          *conn = create_connection();
        }
      }
      break;
    case SERVER_TYPE_RDS:
      m_critical("We support LOCK_ALL and SAFE_NO_LOCK modes for RDS/Aurora. Select one of them to configure --sync-thread-lock-mode");
      break;
    case SERVER_TYPE_MYSQL:
    case SERVER_TYPE_GOOGLE:
      if (get_major() == 8)
      {
        acquire_ddl_lock_function = &send_ddl_lock_instance_backup;
        release_ddl_lock_function = &send_ddl_unlock_instance_backup;
      }
      break;
    case SERVER_TYPE_MARIADB:
      if (((get_major() == 10 && get_secondary() >= 5) || get_major() > 10) && sync_thread_lock_mode != FTWRL && !skip_ddl_locks)
      {
        acquire_ddl_lock_function = &send_mariadb_backup_locks;
        release_ddl_lock_function = NULL;
      }
      break;
  }
}

// LOCK_ALL: without a DDL lock, an ALTER TABLE during the dump waits for the
// workers that hold the table and every worker that opens the table afterwards
// waits for the ALTER, so the dump never ends (issue #2420). With the DDL lock
// the ALTER waits for it without locking the table. UNLOCK TABLES on the main
// connection, sent when the threads have their snapshots, would release the
// DDL lock too, so it is taken on its own connection.
static void determine_lock_all_ddl_locking_functions(MYSQL **conn)
{
  ddl_lock_optional = TRUE;
  if (get_product() == SERVER_TYPE_RDS)
  {
    if (get_major() >= 8)
    {
      acquire_ddl_lock_function = &send_ddl_lock_instance_backup;
      release_ddl_lock_function = &send_ddl_unlock_instance_backup;
    }
  }
  else
    determine_best_ddl_locking_functions(conn);
  if (acquire_ddl_lock_function != NULL && *conn == main_connection)
    *conn = create_connection();
}

static void set_default_write_lock_function()
{
  acquire_global_write_lock_function = &send_flush_table_with_read_lock;
  release_global_write_lock_function = &send_unlock_tables;
}

// START TRANSACTION WITH CONSISTENT SNAPSHOT FROM SESSION and the
// Binlog_snapshot_* status variables are available on Percona Server 5.7+
static gboolean server_supports_snap_clone()
{
  return get_product() == SERVER_TYPE_PERCONA &&
         (get_major() > 5 || (get_major() == 5 && get_secondary() >= 7));
}

static gboolean server_log_bin = FALSE;
static gboolean server_gtid_mode = FALSE;

static void detect_binlog_settings(MYSQL *conn)
{
  struct M_ROW *mr = m_store_result_single_row(conn, "SELECT @@log_bin, @@gtid_mode", "Error getting log_bin and gtid_mode", NULL);
  if (mr->res && mr->row)
  {
    server_log_bin = mr->row[0] && atoi(mr->row[0]) == 1;
    server_gtid_mode = mr->row[1] && !g_ascii_strcasecmp(mr->row[1], "ON");
  }
  m_store_result_row_free(mr);
}

// The snapshot is always consistent, but the binlog position taken from
// Binlog_snapshot_file/position is only guaranteed to match it with GTID
static gboolean snap_clone_binlog_position_is_safe()
{
  return !server_log_bin || server_gtid_mode;
}

static void check_snap_clone_mode()
{
  if (!server_supports_snap_clone())
    m_critical("--sync-thread-lock-mode=SNAP_CLONE requires Percona Server 5.7 or newer");

  if (!snap_clone_binlog_position_is_safe())
    g_warning("--sync-thread-lock-mode=SNAP_CLONE with log_bin=ON and gtid_mode=OFF: the binary log position might not match the snapshot");

  g_message("Using extended STWCS syntax with the optional FROM SESSION clause which doesn't need to lock the database to sync the threads");

  // Only LOCK TABLES FOR BACKUP blocks writes on non transactional tables
  if (acquire_ddl_lock_function != &send_percona57_lock_tables_for_backup && !trx_tables)
    non_transactional_tables_unlocked = TRUE;
}

static void determine_AUTO_locking_functions()
{
  switch (get_product())
  {
    case SERVER_TYPE_PERCONA:
      if (server_supports_snap_clone() && snap_clone_binlog_position_is_safe())
        sync_thread_lock_mode = SNAP_CLONE;
      else if (get_major() == 5 && get_secondary() == 7 && !no_backup_locks && !skip_ddl_locks)
      {
        acquire_global_write_lock_function = &send_percona57_lock_binlog_for_backup;
        release_global_write_lock_function = &send_unlock_binlogs;
      }
      else
        set_default_write_lock_function();
      break;
    case SERVER_TYPE_RDS:
      m_critical("We support LOCK_ALL and SAFE_NO_LOCK modes for RDS/Aurora. Select one of them to configure --sync-thread-lock-mode");
      break;
    case SERVER_TYPE_MARIADB:
      if (((get_major() == 10 && get_secondary() >= 5) || get_major() > 10) && !skip_ddl_locks)
      {
        acquire_global_write_lock_function = &send_backup_stage_on_block_commit;
        release_global_write_lock_function = &send_backup_stage_end;
      }
      else
        set_default_write_lock_function();
      break;
    case SERVER_TYPE_TIDB:
      acquire_global_write_lock_function = &initialize_tidb_snapshot;
      break;
    default:
      set_default_write_lock_function();
  }
}

// see write_database_on_disk() for db write to metadata

void print_dbt_on_metadata_gstring(struct db_table *dbt, GString *data)
{
  char *name = newline_protect(dbt->database->source_database);
  char *table = newline_protect(dbt->table);
  g_mutex_lock(dbt->chunks_mutex);
  gchar *lkey = build_dbt_key(dbt->database->database_name_in_filename, dbt->table_filename);
  g_string_append_printf(data, "\n[%s]\n", lkey);
  g_string_append_printf(data, "real_table_name=%s\nrows = %" G_GINT64_FORMAT "\n", table, dbt->rows);
  g_free(name);
  g_free(lkey);
  g_free(table);
  if (dbt->is_sequence)
    g_string_append_printf(data, "is_sequence = 1\n");
  if (dbt->is_view)
    g_string_append_printf(data, "is_view = 1\n");
  if (dbt->dump_history)
    g_string_append_printf(data, "system_versioning_history = 1\n");
  if (dbt->checksum.data)
    g_string_append_printf(data, "data_checksum = %s\n", dbt->checksum.data);
  if (dbt->checksum.schema)
    g_string_append_printf(data, "schema_checksum = %s\n", dbt->checksum.schema);
  if (dbt->checksum.index)
    g_string_append_printf(data, "indexes_checksum = %s\n", dbt->checksum.index);
  if (dbt->checksum.trigger)
    g_string_append_printf(data, "triggers_checksum = %s\n", dbt->checksum.trigger);
  // Only if the table was split
  if (dbt->data_files_order)
    g_string_append_printf(data, "%s = %s\n", DATA_FILES_ORDER, dbt->data_files_order);
  // --partition-per-file: partition_<file number> = <partition name>
  if (dbt->partition_files)
    g_string_append(data, dbt->partition_files->str);
  g_mutex_unlock(dbt->chunks_mutex);
}

static void print_dbt_on_metadata(FILE *mdfile, struct db_table *dbt)
{
  GString *data = g_string_sized_new(100);
  print_dbt_on_metadata_gstring(dbt, data);
  fprintf(mdfile, "%s", data->str);
  if (check_row_count && !dbt->object_to_export.no_data && (dbt->rows != dbt->rows_total))
  {
    m_critical("Row count mismatch found for %s.%s: got %u of %u expected",
        dbt->database->source_database, dbt->table, dbt->rows, dbt->rows_total);
  }
}

static void send_lock_all_tables(MYSQL *conn)
{
  // LOCK ALL TABLES
  GString   *query = g_string_sized_new(16777216);
  MYSQL_RES *res = NULL;
  MYSQL_ROW  row;
  gchar     *dbtb = NULL;
  gchar    **dt = NULL;
  GList     *tables_lock = NULL;
  GList     *iter = NULL;
  guint      success = 0;
  guint      retry = 0;

  if (tables)
  {
    for (guint i = 0; tables[i] != NULL; i++)
    {
      dt = g_strsplit(tables[i], ".", 0);
      g_string_printf(query, "SHOW TABLES IN %s LIKE '%s'", dt[0], dt[1]);
      res = m_store_result_critical(conn, query->str, "Error showing tables in: %s - Could not execute query", dt[0]);
      if (res)
      {
        while ((row = mysql_fetch_row(res)))
        {
          if (check_skiplist(dt[0], row[0]))
            continue;
          if (is_mysql_special_tables(dt[0], row[0]))
            continue;
          if (!eval_regex(dt[0], row[0]))
            continue;
          dbtb = g_strdup_printf("%s%s%s.%s%s%s", identifier_quote_character_str, dt[0], identifier_quote_character_str, identifier_quote_character_str, row[0], identifier_quote_character_str);
          tables_lock = g_list_prepend(tables_lock, dbtb);
        }
      }
    }
    tables_lock = g_list_reverse(tables_lock);
  }
  else
  {
    if (source_db)
    {
      GString *db_quoted_list = NULL;
      guint    i = 0;
      db_quoted_list = g_string_sized_new(strlen(source_db));
      g_string_append_printf(db_quoted_list, "'%s'", db_items[i]);
      i++;
      for (; i < g_strv_length(db_items); i++)
      {
        g_string_append_printf(db_quoted_list, ",'%s'", db_items[i]);
      }

      g_string_printf(
          query,
          "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES "
          "WHERE TABLE_SCHEMA in (%s) AND TABLE_TYPE ='BASE TABLE'",
          db_quoted_list->str);
    }
    else
    {
      g_string_printf(
          query,
          "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES "
          "WHERE TABLE_TYPE ='BASE TABLE' AND TABLE_SCHEMA NOT IN "
          "('information_schema', 'performance_schema', 'data_dictionary')");
    }
    res = m_store_result_critical(conn, query->str, "Couldn't get table list for lock all tables", NULL);
    if (res)
    {
      while ((row = mysql_fetch_row(res)))
      {
        // no need to check if the tb exists in the tables.
        if (check_skiplist(row[0], row[1]))
          continue;
        if (is_mysql_special_tables(row[0], row[1]))
          continue;
        if (!eval_regex(row[0], row[1]))
          continue;
        dbtb = g_strdup_printf("%s%s%s.%s%s%s", identifier_quote_character_str, row[0], identifier_quote_character_str, identifier_quote_character_str, row[1], identifier_quote_character_str);
        tables_lock = g_list_prepend(tables_lock, dbtb);
      }
    }
  }
  if (g_list_length(tables_lock) > 0)
  {
    // Try three times to get the lock, this is in case of tmp tables
    // disappearing
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Initialing Lock All tables",
          "EVENT", "lock_all_tables",
          "PHASE", "lock_all_tables",
          "STATUS", "started",
          NULL);
    }
    else
    {
      g_message("Initialing Lock All tables");
    }
    while (g_list_length(tables_lock) > 0 && !success && retry < 4)
    {
      g_string_set_size(query, 0);
      g_string_append(query, "LOCK TABLE ");
      for (iter = tables_lock; iter != NULL; iter = iter->next)
      {
        g_string_append_printf(query, " %s READ,", (char *)iter->data);
      }
      g_strrstr(query->str, ",")[0] = ' ';

      if (m_query_warning(conn, query->str, "Lock Table failed", NULL))
      {
        gchar  *failed_table = NULL;
        gchar **tmp_fail;

        tmp_fail = g_strsplit(mysql_error(conn), "'", 0);
        tmp_fail = g_strsplit(tmp_fail[1], ".", 0);
        failed_table = g_strdup_printf("`%s`.`%s`", tmp_fail[0], tmp_fail[1]);
        for (iter = tables_lock; iter != NULL; iter = iter->next)
        {
          if (strcmp(iter->data, failed_table) == 0)
          {
            tables_lock = g_list_remove(tables_lock, iter->data);
          }
        }
        g_free(tmp_fail);
        g_free(failed_table);
      }
      else
      {
        //        g_message("LOCK TABLES: %s", query->str);
        success = 1;
      }
      retry += 1;
      if (!success && g_list_length(tables_lock) > 0 && retry < 4)
      {
        dump_summary_note_retry();
      }
    }
    if (!success)
    {
      m_critical("Lock all tables fail: %s", mysql_error(conn));
    }
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Lock All tables completed",
          "EVENT", "lock_all_tables",
          "PHASE", "lock_all_tables",
          "STATUS", "finished",
          NULL);
    }
    else
    {
      g_message("Lock All tables completed");
    }
  }
  else
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_WARNING,
          "MESSAGE", "No table found to lock",
          "EVENT", "lock_all_tables",
          "PHASE", "lock_all_tables",
          "STATUS", "cancelled",
          "FATAL", "false",
          "RETRYABLE", "false",
          NULL);
    }
    else
    {
      g_warning("No table found to lock");
    }
    //    exit(EXIT_FAILURE);
  }
  mysql_free_result(res);
  g_free(query->str);
  g_list_free(tables_lock);
}

static void set_replica_status_consistency(MYSQL *conn)
{
  replica_status_consistency = REPLICA_STATUS_NOT_CONSISTENT;
  if (acquire_global_write_lock_function == &send_flush_table_with_read_lock)
  {
    replica_status_lock = "FTWRL";
    replica_status_consistency = REPLICA_STATUS_CONSISTENT;
  }
  else if (acquire_global_write_lock_function == &send_backup_stage_on_block_commit)
  {
    replica_status_lock = "BACKUP STAGE BLOCK_COMMIT";
    replica_status_consistency = REPLICA_STATUS_CONSISTENT;
  }
  else if (acquire_global_write_lock_function == &send_percona57_lock_binlog_for_backup)
  {
    // It only blocks the replica commits that are written to the binary log
    replica_status_lock = "LOCK BINLOG FOR BACKUP";
    struct M_ROW *mr = m_store_result_single_row(conn, "SELECT @@log_slave_updates", "Error getting log_slave_updates", NULL);
    if (mr->res && mr->row && mr->row[0] && g_ascii_strtoull(mr->row[0], NULL, 10) == 1)
      replica_status_consistency = REPLICA_STATUS_CONSISTENT;
    m_store_result_row_free(mr);
  }
  else if (acquire_global_write_lock_function == &send_lock_all_tables)
  {
    replica_status_lock = "LOCK_ALL";
    replica_status_consistency = REPLICA_STATUS_DUMPED_TABLES_ONLY;
  }
  else
    replica_status_lock = syncthreadlockmode2str(sync_thread_lock_mode);
}

guint isms = 0;

/* The channels whose SQL thread m_stop_replica() stopped. */
struct stopped_replica_channel
{
  gchar *name;
  gchar *start;
};
static GPtrArray *stopped_replica_channels = NULL;

static void free_stopped_replica_channel(gpointer data)
{
  struct stopped_replica_channel *c = data;
  g_free(c->name);
  g_free(c->start);
  g_free(c);
}

/* channel name -> GINT_TO_POINTER(1) if mydumper stopped its SQL thread, 2 if
   the SQL thread was not running. */
static GHashTable *replica_channel_sql_thread = NULL;

static void record_replica_channel(const gchar *channel, gboolean stopped)
{
  if (!replica_channel_sql_thread)
    replica_channel_sql_thread = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
  g_hash_table_insert(replica_channel_sql_thread, g_strdup(channel), GINT_TO_POINTER(stopped ? 1 : 2));
}

const gchar *replica_channel_sql_thread_note(const gchar *channel)
{
  if (!replica_channel_sql_thread)
    return NULL;
  switch (GPOINTER_TO_INT(g_hash_table_lookup(replica_channel_sql_thread, channel ? channel : "")))
  {
    case 1:
      return "running, stopped by mydumper during the dump and started again";
    case 2:
      return "not running, left stopped by mydumper";
  }
  return NULL;
}

static gboolean first_channel_named(MYSQL_RES *res, guint channel_field)
{
  mysql_data_seek(res, 0);
  MYSQL_ROW row = mysql_fetch_row(res);
  mysql_data_seek(res, 0);
  return row && row[channel_field] && *row[channel_field];
}

/* Builds the STOP/START SQL_THREAD statement for one channel. Without
   per_channel (a single unnamed channel) it is the plain statement, as before
   #1876. MariaDB names the connection after the SLAVE/REPLICA keyword; MySQL
   uses FOR CHANNEL. RDS has its own procedures for a named channel. */
static gchar *replica_channel_command(const gchar *command, const gchar *channel, gboolean per_channel, gboolean start)
{
  if (!per_channel)
    return g_strdup(command);
  GString *q = g_string_new(NULL);
  for (const gchar *c = channel; *c; c++)
  {
    if (*c == '\'' || *c == '\\')
      g_string_append_c(q, *c);
    g_string_append_c(q, *c);
  }
  gchar *quoted = g_string_free(q, FALSE);
  gchar *r = NULL;
  if (source_control_command == AWS)
    r = *channel ? g_strdup_printf("CALL mysql.rds_%s_replication_for_channel('%s')", start ? "start" : "stop", quoted) : g_strdup(command);
  else if (get_product() == SERVER_TYPE_MARIADB)
  {
    // "STOP SLAVE SQL_THREAD" -> "STOP SLAVE 'name' SQL_THREAD"
    const gchar *thread = g_strrstr(command, " SQL_THREAD");
    r = thread ? g_strdup_printf("%.*s '%s'%s", (int)(thread - command), command, quoted, thread) : g_strdup(command);
  }
  else
    r = g_strdup_printf("%s FOR CHANNEL '%s'", command, quoted);
  g_free(quoted);
  return r;
}

static void log_replica_channel(const gchar *channel, const gchar *status, const gchar *command, const gchar *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  gchar *msg = g_strdup_vprintf(fmt, args);
  va_end(args);
  if (machine_log_json_enabled())
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", msg,
        "EVENT", command ? "replication_command" : "replication_status",
        "PHASE", "replication",
        "STATUS", status,
        "CHANNEL", channel,
        command ? "COMMAND" : NULL, command,
        NULL);
  }
  else
  {
    g_message("%s", msg);
  }
  g_free(msg);
}

/* Starts again the SQL thread of the channels that m_stop_replica() stopped,
   and only those. A channel that fails to start stays in the list. */
static void m_start_replica(MYSQL *conn)
{
  guint i = 0;
  while (stopped_replica_channels && i < stopped_replica_channels->len)
  {
    struct stopped_replica_channel *c = g_ptr_array_index(stopped_replica_channels, i);
    log_replica_channel(c->name, "finished", "start_replica", "Starting replica SQL thread of channel '%s': %s", c->name, c->start);
    gboolean failed = m_query_warning(conn, c->start, "Not able to start replica: channel '%s'", c->name);
    if (source_control_command == AWS)
      discard_mysql_output(conn);
    if (failed)
      i++;
    else
      g_ptr_array_remove_index(stopped_replica_channels, i);
  }
  replica_stopped = stopped_replica_channels && stopped_replica_channels->len > 0;
}

static void m_stop_replica(MYSQL *conn)
{
  MYSQL_RES *slave = NULL;
  MYSQL_RES *rest = NULL;
  if (get_product() == SERVER_TYPE_MARIADB)
  {
    rest = m_store_result(conn, "SELECT @@default_master_connection", m_warning, "Variable @@default_master_connection not found", NULL);
    if (rest != NULL && mysql_num_rows(rest))
    {
      mysql_free_result(rest);
      if (machine_log_json_enabled())
      {
        machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
            "MESSAGE", "Multisource slave detected.",
            "EVENT", "replication_topology",
            "PHASE", "replication",
            "STATUS", "detected",
            "MODE", "multisource",
            NULL);
      }
      else
      {
        g_message("Multisource slave detected.");
      }
      isms = 1;
    }
  }

  const gchar *show_status = isms ? show_all_replicas_status : show_replica_status;
  m_query_critical(conn, show_status, "Error executing %s", show_status);

  slave = mysql_store_result(conn);

  if (!slave || mysql_num_rows(slave) == 0)
  {
    goto cleanup;
  }

  /* One row per channel (MySQL) or connection (MariaDB): stop only the SQL
     threads that are running, so that m_start_replica() does not start a
     channel that was stopped on purpose (#1876). */
  MYSQL_FIELD *fields = mysql_fetch_fields(slave);
  guint        num_fields = mysql_num_fields(slave);
  gint         channel_field = -1, sql_running_field = -1;
  for (guint i = 0; i < num_fields; i++)
  {
    if (!strcasecmp("Channel_Name", fields[i].name) || !strcasecmp("Connection_name", fields[i].name))
      channel_field = i;
    else if (!strcasecmp("Replica_SQL_Running", fields[i].name) || !strcasecmp("Slave_SQL_Running", fields[i].name))
      sql_running_field = i;
  }
  /* A single unnamed channel keeps the statements without channel name. */
  gboolean  per_channel = channel_field >= 0 && (mysql_num_rows(slave) > 1 || first_channel_named(slave, channel_field));
  MYSQL_ROW row;
  while ((row = mysql_fetch_row(slave)))
  {
    const gchar *channel = channel_field >= 0 && row[channel_field] ? row[channel_field] : "";
    gboolean     running = sql_running_field < 0 || (row[sql_running_field] && !strcasecmp(row[sql_running_field], "Yes"));
    if (!running)
    {
      log_replica_channel(channel, "not_running", NULL, "Replica channel '%s': SQL thread is not running, it will not be stopped nor started", channel);
      record_replica_channel(channel, FALSE);
      continue;
    }
    gchar *stop = replica_channel_command(stop_replica_sql_thread, channel, per_channel, FALSE);
    log_replica_channel(channel, "started", "stop_replica", "Stopping replica SQL thread of channel '%s': %s", channel, stop);
    if (!m_query_warning(conn, stop, "Not able to stop replica: channel '%s'", channel))
    {
      record_replica_channel(channel, TRUE);
      struct stopped_replica_channel *c = g_new(struct stopped_replica_channel, 1);
      c->name = g_strdup(channel);
      c->start = replica_channel_command(start_replica_sql_thread, channel, per_channel, TRUE);
      if (!stopped_replica_channels)
        stopped_replica_channels = g_ptr_array_new_with_free_func(free_stopped_replica_channel);
      g_ptr_array_add(stopped_replica_channels, c);
      replica_stopped = TRUE;
    }
    if (source_control_command == AWS)
      discard_mysql_output(conn);
    g_free(stop);
  }

cleanup:
  if (slave)
    mysql_free_result(slave);
}

static void get_binlog_position(MYSQL *conn, char **masterlog, char **masterpos, char **mastergtid)
{
  trace("Getting binary log position");
  // --source-data=-1: servers without binary log, like ClickHouse
  if (source_data.skip_position)
    return;
  struct M_ROW *mr = m_store_result_row(conn, show_binary_log_status, m_warning, m_message, "Couldn't get master position", NULL);
  if (mr->row)
  {
    *masterlog = g_strdup(mr->row[0]);
    *masterpos = g_strdup(mr->row[1]);
    // Oracle/Percona GTID
    if (mysql_num_fields(mr->res) == 5)
    {
      *mastergtid = g_strdup(remove_new_line(mr->row[4]));
    }
    else
    {
      // Let's try with MariaDB 10.x
      // Use gtid_binlog_pos due to issue with gtid_current_pos with galera
      // cluster, gtid_binlog_pos works as well with normal mariadb server
      // https://jira.mariadb.org/browse/MDEV-10279
      m_store_result_row_free(mr);
      mr = m_store_result_row(conn, "SELECT @@gtid_binlog_pos", NULL, NULL, "Failed to get @@gtid_binlog_pos", NULL);
      if (mr->row)
      {
        *mastergtid = g_strdup(remove_new_line(mr->row[0]));
      }
    }
  }
  m_store_result_row_free(mr);
}

static void acquire_ddl_lock(MYSQL *second_conn)
{
  if (acquire_ddl_lock_function == NULL)
    return;
  if (machine_log_json_enabled())
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "Acquiring DDL lock",
        "EVENT", "lock",
        "PHASE", "ddl_lock",
        "STATUS", "started",
        NULL);
  }
  else
  {
    g_message("Acquiring DDL lock");
  }
  acquire_ddl_lock_function(second_conn);
}

// Percona Server: coordinates of the consistent snapshot opened on conn
static void get_binlog_snapshot_position(MYSQL *conn, char **log, char **pos, char **gtid)
{
  trace("Getting binary log position of the snapshot");
  if (source_data.skip_position)
    return;
  MYSQL_RES *res = m_store_result_critical(conn, "SHOW STATUS LIKE 'Binlog_snapshot_%'", "Failed to get the binlog position of the snapshot", NULL);
  MYSQL_ROW  row;
  while ((row = mysql_fetch_row(res)))
  {
    if (!row[1] || !strlen(row[1]))
      continue;
    if (!g_ascii_strcasecmp(row[0], "Binlog_snapshot_file"))
      *log = g_strdup(row[1]);
    else if (!g_ascii_strcasecmp(row[0], "Binlog_snapshot_position"))
      *pos = g_strdup(row[1]);
    else if (!g_ascii_strcasecmp(row[0], "Binlog_snapshot_gtid_executed"))
      *gtid = remove_new_line(g_strdup(row[1]));
  }
  mysql_free_result(res);
  // Without binary log the file is empty and the position is 0
  if (!*log)
  {
    g_free(*pos);
    *pos = NULL;
  }
  trace("Snapshot binlog position: %s %s %s", *log, *pos, *gtid);
}

// MySQL 8.0.17+: binary log coordinates and gtid_executed, collected while
// commits are blocked, so they match each other. Failures are not errors of
// the backup (older server, no BACKUP_ADMIN): the caller falls back to FTWRL
static gboolean get_log_status(MYSQL *conn, gchar **log, gchar **pos, gchar **gtid)
{
  struct M_ROW *mr = m_store_result_row(conn,
      // _utf8mb4: with SET NAMES binary a JSON path can not be a binary string
      "SELECT JSON_UNQUOTE(JSON_EXTRACT(LOCAL, _utf8mb4'$.binary_log_file')), JSON_EXTRACT(LOCAL, _utf8mb4'$.binary_log_position'), JSON_UNQUOTE(JSON_EXTRACT(LOCAL, _utf8mb4'$.gtid_executed')) FROM performance_schema.log_status",
      m_message, m_message, "Couldn't read performance_schema.log_status", NULL);
  gboolean      found = mr->res && mr->row && mr->row[0] && mr->row[1] && mr->row[2];
  if (found)
  {
    *log = g_strdup(mr->row[0]);
    *pos = g_strdup(mr->row[1]);
    *gtid = remove_new_line(g_strdup(mr->row[2]));
  }
  m_store_result_row_free(mr);
  return found;
}

static gboolean same_gtid_set(MYSQL *conn, const gchar *a, const gchar *b)
{
  gchar        *query = g_strdup_printf("SELECT GTID_SUBSET('%s','%s') AND GTID_SUBSET('%s','%s')", a, b, b, a);
  struct M_ROW *mr = m_store_result_row(conn, query, m_message, m_message, "Couldn't compare GTID sets", NULL);
  g_free(query);
  gboolean same = mr->res && mr->row && mr->row[0] && atoi(mr->row[0]) == 1;
  m_store_result_row_free(mr);
  return same;
}

#define SNAP_CLONE_POSITION_RETRIES 50

// Starts the donor snapshot of SNAP_CLONE and returns its binlog coordinates.
// Binlog_snapshot_position might include transactions that are not in the
// snapshot yet, while Binlog_snapshot_gtid_executed matches it. When the
// snapshot has the same gtid_executed that log_status returned just before
// it, nothing was committed in between and the log_status coordinates are
// the ones of the snapshot.
static void start_snap_clone_donor_checked(MYSQL *conn, gchar **log, gchar **pos, gchar **gtid)
{
  guint attempt;
  for (attempt = 0; attempt < SNAP_CLONE_POSITION_RETRIES; attempt++)
  {
    gchar *status_log = NULL, *status_pos = NULL, *status_gtid = NULL;
    if (!get_log_status(conn, &status_log, &status_pos, &status_gtid))
      break;
    m_query_critical(conn, "START TRANSACTION WITH CONSISTENT SNAPSHOT", "Failed to start consistent snapshot", NULL);
    get_binlog_snapshot_position(conn, log, pos, gtid);
    gboolean consistent = *gtid && same_gtid_set(conn, status_gtid, *gtid);
    if (consistent)
    {
      g_free(*log);
      g_free(*pos);
      *log = status_log;
      *pos = status_pos;
      trace("Snapshot binlog position checked with log_status after %u retries: %s %s %s", attempt, *log, *pos, *gtid);
    }
    else
    {
      g_free(status_log);
      g_free(status_pos);
    }
    g_free(status_gtid);
    if (consistent)
      return;
    m_query_critical(conn, "COMMIT", "Failed to release the donor snapshot", NULL);
    g_free(*log);
    g_free(*pos);
    g_free(*gtid);
    *log = *pos = *gtid = NULL;
  }

  // log_status is not available, or commits never stopped long enough:
  // block them while the snapshot starts, like mysqldump --single-transaction
  g_warning("Couldn't check the snapshot binlog position against performance_schema.log_status, blocking commits with FLUSH TABLES WITH READ LOCK to start the snapshot");
  m_query_critical(conn, "FLUSH TABLES WITH READ LOCK", "Couldn't acquire the global read lock to start the snapshot", NULL);
  m_query_critical(conn, "START TRANSACTION WITH CONSISTENT SNAPSHOT", "Failed to start consistent snapshot", NULL);
  get_binlog_snapshot_position(conn, log, pos, gtid);
  m_query_critical(conn, "UNLOCK TABLES", "Couldn't release the global read lock", NULL);
}

// Here is where the backup process start

void start_dump(struct configuration *conf)
{
  memset(conf, 0, sizeof(struct configuration));

  MYSQL           *conn = NULL, *second_conn = NULL;
  char            *metadata_partial_filename, *metadata_filename;
  char            *u;
  struct db_table *dbt = NULL;
  guint            n;
  FILE            *nufile = NULL;
  GThread         *disk_check_thread = NULL;
  GThread         *sthread = NULL;
  FILE            *mdfile = NULL;

  // Initializing process
  if (!show_config)
  {
    if (clear_dumpdir)
      clear_dump_directory(dump_directory);
    else if (!(dirty_dumpdir || merge_dumpdir) && !is_empty_dir(dump_directory))
    {
      g_error("Directory is not empty (use --clear, --dirty or --merge): %s\n", dump_directory);
    }
  }
  check_num_threads();
  if (machine_log_json_enabled())
  {
    gchar *threads_text = g_strdup_printf("%u", num_threads);
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "Using dumper threads",
        "EVENT", "dumper_threads",
        "PHASE", "startup",
        "STATUS", "started",
        "THREADS", threads_text,
        NULL);
    g_free(threads_text);
  }
  else
  {
    g_message("Using %u dumper threads", num_threads);
  }

  initialize_start_dump();
  initialize_common();
  initialize_create_jobs(conf);
  initialize_connection(MYDUMPER);
  initialize_masquerade();
  conn = create_main_connection();

  // Loads the tables from -T and files (--omit-from-file/--include-from-file) into
  // global variables: tables
  load_tables();

  initialize_regex(partition_regex);

  // Connecting to the database
  //  conn = create_main_connection();
  main_connection = conn;
  second_conn = conn;
  conf->use_any_index = 1;

  // Prefetch table metadata if --bulk-metadata-prefetch is enabled
  if (bulk_metadata_prefetch)
    prefetch_table_metadata(conn);

  if (disk_limits != NULL)
  {
    conf->pause_resume = g_async_queue_new();
    disk_check_thread = m_thread_new("mon_disk", monitor_disk_space_thread, conf->pause_resume, "Monitor thread could not be created");
  }

  //  GThread *throttling_thread =
  if (throttle_variable)
    m_thread_new("mon_thro", monitor_throttling_thread, NULL, "Monitor throttling thread could not be created");

  // signal_thread is disable if daemon mode (it has its own) or with
  // --kill-at-once, where Ctrl+c keeps its default action
  if (!daemon_mode && !kill_at_once)
    sthread = m_thread_new("signal", signal_thread, conf, "Signal thread could not be created");

  // Initializing METADATA file
  if (stream)
    metadata_partial_filename = g_strdup_printf("%s/metadata.header", dump_directory);
  else
    metadata_partial_filename = g_strdup_printf("%s/metadata.partial", dump_directory);
  metadata_filename = g_strdup_printf("%s/metadata", dump_directory);

  if (merge_dumpdir)
    if (g_rename(metadata_filename, metadata_partial_filename))
      m_critical("We were not able to rename metadata (%s) file to %s", metadata_filename, metadata_partial_filename);

  mdfile = g_fopen(metadata_partial_filename, "a");
  if (!mdfile)
  {
    m_critical("Couldn't create metadata file %s (%s)", metadata_partial_filename, strerror(errno));
  }
  else
  {
    dump_summary_note_file_created();
  }

  // Initializing NOT UPDATED TABLES feature
  if (updated_since > 0)
  {
    u = g_strdup_printf("%s/not_updated_tables", dump_directory);
    nufile = g_fopen(u, "w");
    if (!nufile)
    {
      m_critical("Couldn't write not_updated_tables file (%d)", errno);
    }
    else
    {
      dump_summary_note_file_created();
    }
    get_not_updated(conn, nufile);
  }

  // If we are locking, we need to be sure there is no long running queries
  if (sync_thread_lock_mode != NO_LOCK && sync_thread_lock_mode != SAFE_NO_LOCK && is_mysql_like())
  {
    // We check SHOW PROCESSLIST, and if there're queries
    // larger than preset value, we terminate the process.
    // This avoids stalling whole server with flush.
    long_query_wait(conn);
  }

  // Recoring that backup has started
  GDateTime *datetime = g_date_time_new_now_local();
  char      *datetimestr = g_date_time_format(datetime, "\%Y-\%m-\%d \%H:\%M:\%S");
  g_date_time_unref(datetime);
  fprintf(mdfile, "# Started dump at: %s\n", datetimestr);
  if (machine_log_json)
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "dump started",
        "EVENT", "dump_started",
        "PHASE", "dump_start",
        "STATUS", "started",
        "STARTED_AT", datetimestr,
        NULL);
  }
  else
  {
    g_message("Started dump at: %s", datetimestr);
  }
  g_free(datetimestr);

  /* Write dump config into beginning of metadata, stream this first */
  g_assert(identifier_quote_character == BACKTICK || identifier_quote_character == DOUBLE_QUOTE);
  const char *qc = identifier_quote_character == BACKTICK ? "BACKTICK" : "DOUBLE_QUOTE";
  fprintf(mdfile, "[config]\nquote-character = %s\n", qc);
  if (load_data || csv)
    fprintf(mdfile, "local-infile = 1\n");
  fprintf(mdfile, "\n[myloader_session_variables]");
  fprintf(mdfile, "\nSQL_MODE=%s /*!40101\n", sql_mode);
  fflush(mdfile);

  // Initializing stream backup
  if (stream)
  {
    if (exec_command)
      g_error("--exec and --stream are not comptabile, use --exec-per-thread instead as file extension is needed to stream the out file");
    initialize_stream();
    dump_summary_note_external_file_size(mdfile);
    fclose(mdfile);
    stream_queue_push(NULL, g_strdup(metadata_partial_filename));
    metadata_partial_filename = g_strdup_printf("%s/metadata.partial", dump_directory);
    mdfile = g_fopen(metadata_partial_filename, "w");
    if (!mdfile)
    {
      m_critical("Couldn't create metadata file %s (%s)", metadata_partial_filename, strerror(errno));
    }
    else
    {
      dump_summary_note_file_created();
    }
  }

  // Initializing exec_command
  if (exec_command != NULL)
    initialize_exec_command();

  // Write replica information
  if (get_product() != SERVER_TYPE_TIDB)
  {
    if (replica_data.enabled)
      m_stop_replica(conn);
  }

  // Determine the locking mechanisim that is going to be used
  // and send locks to database if needed
  switch (sync_thread_lock_mode)
  {
    case NO_LOCK:
      g_message("Executing in NO_LOCK mode, we are not able to ensure that backup will be consistent");
      break;
    case SAFE_NO_LOCK:
      g_message("Executing in SAFE_NO_LOCK mode. This backup will fail if all threads are not in the same point in time, which ensures consistency");
      break;
    case LOCK_ALL:
      if (!skip_ddl_locks)
        determine_lock_all_ddl_locking_functions(&second_conn);
      // Sent after the DDL lock, like the global lock of the other modes
      acquire_global_write_lock_function = &send_lock_all_tables;
      release_global_write_lock_function = &send_unlock_tables;
      break;
    case AUTO:
      if (get_product() == SERVER_TYPE_PERCONA)
        detect_binlog_settings(conn);
      if (!skip_ddl_locks)
        determine_best_ddl_locking_functions(&second_conn);
      determine_AUTO_locking_functions();
      break;
    case FTWRL:
      if (!skip_ddl_locks)
        determine_best_ddl_locking_functions(&second_conn);
      set_default_write_lock_function();
      break;
    case SNAP_CLONE:
      if (server_supports_snap_clone())
        detect_binlog_settings(conn);
      if (!skip_ddl_locks)
        determine_best_ddl_locking_functions(&second_conn);
      break;
    case GTID:
      g_message("Using binlog_snapshot_gtid_executed which doesn't lock the database but uses best effort to sync the threads");
      if (!skip_ddl_locks)
        determine_best_ddl_locking_functions(&second_conn);
      break;
  }

  if (sync_thread_lock_mode == SNAP_CLONE)
    check_snap_clone_mode();

  if (get_product() != SERVER_TYPE_TIDB && !replica_data.enabled)
    set_replica_status_consistency(conn);

  // LOCK TABLES FOR BACKUP (Percona Server 5.7) also blocks writes on
  // non-transactional tables. Taken before FTWRL, such a write waits for it
  // with the table open and the FLUSH TABLES of FTWRL waits for that table
  // forever. Taken after FTWRL, the writes are already blocked by the global
  // read lock, which is requested before opening the tables.
  gboolean ddl_lock_after_global_lock = acquire_ddl_lock_function == &send_percona57_lock_tables_for_backup &&
                                        acquire_global_write_lock_function == &send_flush_table_with_read_lock;
  if (!ddl_lock_after_global_lock)
    acquire_ddl_lock(second_conn);

  if (acquire_global_write_lock_function != NULL)
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Acquiring Global lock",
          "EVENT", "lock",
          "PHASE", "global_lock",
          "STATUS", "started",
          NULL);
    }
    else
    {
      g_message("Acquiring Global lock");
    }
    acquire_global_write_lock_function(conn);
  }

  // TiDB: every thread reads at the tidb_snapshot, which makes the backup
  // consistent without locks. AUTO takes it as its global lock; the other lock
  // modes take it here, or the threads would set tidb_snapshot to NULL.
  if (get_product() == SERVER_TYPE_TIDB && acquire_global_write_lock_function != &initialize_tidb_snapshot)
    initialize_tidb_snapshot(conn);

  if (ddl_lock_after_global_lock)
    acquire_ddl_lock(second_conn);

  // The FLUSH may have waited for a long time, a signal could have arrived meanwhile
  if (shutdown_triggered)
    cancel_dump(conn, second_conn);

  // TODO: this should be deleted on future releases.
  server_version = mysql_get_server_version(conn);
  if (server_version < 40108)
  {
    m_query_warning(conn, "CREATE TABLE IF NOT EXISTS mysql.mydumperdummy (a INT) ENGINE=INNODB", "Not able to create dummy table for InnoDB", NULL);
    need_dummy_read = 1;
  }
  // TODO: MySQL also supports PACKAGE (Percona?)
  // server_version can not be used here: MariaDB 10 sends its version as
  // 5.5.5-10.x and the MySQL client library reads it as 50505.
  if (get_product() != SERVER_TYPE_MARIADB || get_major() < 10 || (get_major() == 10 && get_secondary() < 3))
    nroutines = 2;

  MYSQL_RES *rest = NULL;
  // tokudb do not support consistent snapshot
  if (!m_pstrstr(ignore_engines, "tokudb"))
  {
    rest = m_store_result(conn, "SELECT @@tokudb_version", m_message, "@@tokudb_version not found", NULL);
    if (rest)
    {
      if (mysql_num_rows(rest))
      {
        g_message("TokuDB detected, creating dummy table for CS");
        m_query_warning(conn, "CREATE TABLE IF NOT EXISTS mysql.tokudbdummy (a INT) ENGINE=TokuDB", "Not able to create dummy table for TokuDB", NULL);
        need_dummy_toku_read = 1;
      }
      mysql_free_result(rest);
    }
  }

  if (need_dummy_read)
  {
    rest = m_store_result(conn, "SELECT /*!40001 SQL_NO_CACHE */ * FROM mysql.mydumperdummy", m_warning, "Select on mysql.mydumperdummy has failed", NULL);
    if (rest)
      mysql_free_result(rest);
  }
  if (need_dummy_toku_read)
  {
    rest = m_store_result(conn, "SELECT /*!40001 SQL_NO_CACHE */ * FROM mysql.tokudbdummy", m_warning, "Select on mysql.tokudbdummy has failed", NULL);
    if (rest)
      mysql_free_result(rest);
  }
  trace("Initializing the configuration");
  // Initializing the configuration

  conf->initial_queue = g_async_queue_new();
  conf->initial_completed_queue = g_async_queue_new();

  conf->schema_queue = g_async_queue_new();
  conf->post_data_queue = g_async_queue_new();
  conf->transactional.queue = g_async_queue_new();
  conf->transactional.defer = g_async_queue_new();
  // These are initialized in the guts of initialize_start_dump() above
  g_assert(give_me_another_transactional_chunk_step_queue &&
           give_me_another_non_transactional_chunk_step_queue &&
           transactional_table &&
           non_transactional_table);
  conf->transactional.request_chunk = give_me_another_transactional_chunk_step_queue;
  conf->transactional.num_threads = num_threads;
  conf->transactional.table_list = transactional_table;
  conf->transactional.descr = "transactional";
  conf->ready = g_async_queue_new();
  conf->non_transactional.queue = g_async_queue_new();
  conf->non_transactional.defer = g_async_queue_new();
  conf->non_transactional.request_chunk = give_me_another_non_transactional_chunk_step_queue;
  // The workers, unless start_non_transactional_threads() changes it
  conf->non_transactional.num_threads = num_threads;
  conf->non_transactional.table_list = non_transactional_table;
  conf->non_transactional.descr = "non-transactional";
  conf->ready_non_transactional_queue = g_async_queue_new();
  conf->unlock_tables = g_async_queue_new();
  conf->gtid_pos_checked = g_async_queue_new();
  conf->are_all_threads_in_same_pos = g_async_queue_new();
  conf->db_ready = g_async_queue_new();
  conf->source_and_replica_status_queue = g_async_queue_new();
  // The queues and table lists the PMM metrics read exist from here on.
  start_pmm_thread(conf);
  ready_table_dump_mutex = g_rec_mutex_new();
  g_rec_mutex_lock(ready_table_dump_mutex);

  trace("Begin Job Creation");
  // Begin Job Creation

  // Create metadata job
  if (is_mysql_like())
    create_job_to_write_source_and_replica_status(mdfile);
  else
    g_async_queue_push(conf->source_and_replica_status_queue, GINT_TO_POINTER(1));

  trace("Create tablespace jobs");
  // Create tablespace jobs
  if (dump_tablespaces)
  {
    create_job_to_dump_tablespaces();
  }

  // There are 3 ways to dump tables based on the filters
  // - Specific tables
  // - Specific databases
  // - All databases
  //
  // if tables and db both exists , should not call dump_database_thread
  if (tables && g_strv_length(tables) > 0)
  {
    trace("Specific tables");
    create_job_to_dump_table_list(tables);
  }
  else if (db_items && g_strv_length(db_items) > 0)
  {
    trace("Specific databases");
    guint i = 0;
    for (i = 0; i < g_strv_length(db_items); i++)
    {
      struct database *this_db = get_database(conn, db_items[i], !no_schemas);
      create_job_to_dump_database(this_db);
    }
  }
  else
  {
    trace("All databases");
    create_job_to_dump_all_databases();
  }

  trace("End Job Creation");
  // End Job Creation

  gchar *source_log = NULL;
  gchar *source_pos = NULL;
  gchar *source_gtid = NULL;

  if (sync_thread_lock_mode == SNAP_CLONE)
  {
    // The donor transaction: every worker clones this snapshot, and the
    // Binlog_snapshot_* status variables give its exact binlog coordinates
    set_transaction_isolation_level_repeatable_read(conn);
    // On Percona Server 5.7 Binlog_snapshot_position might include a commit
    // that is not visible yet in the snapshot. Blocking the binlog during the
    // few milliseconds that START TRANSACTION takes avoids it
    // On 8.0 and newer it happens too, and LOCK BINLOG FOR BACKUP does not
    // exist anymore: start_snap_clone_donor_checked() checks the snapshot
    // against performance_schema.log_status instead
    if (get_major() >= 8 && server_log_bin && server_gtid_mode)
      start_snap_clone_donor_checked(conn, &initial_source_log, &initial_source_pos, &initial_source_gtid);
    else
    {
      gboolean binlog_locked = get_major() == 5 && server_log_bin && !no_backup_locks &&
                               !m_query_verbose(conn, "LOCK BINLOG FOR BACKUP", m_warning, "Couldn't acquire LOCK BINLOG FOR BACKUP, the binlog position might be one transaction ahead of the snapshot", NULL);
      m_query_critical(conn, "START TRANSACTION WITH CONSISTENT SNAPSHOT", "Failed to start consistent snapshot", NULL);
      if (binlog_locked)
        send_unlock_binlogs(conn);
      get_binlog_snapshot_position(conn, &initial_source_log, &initial_source_pos, &initial_source_gtid);
    }

    // Starting the chunk builder
    start_chunk_builder(conf);

    // Workers must not reconnect, they would lose the cloned snapshot
    it_is_a_consistent_backup = TRUE;

    // Starting the workers threads, which returns once all of them cloned the snapshot
    initialize_snapshot_cloning_session_id(mysql_thread_id(conn));
    start_working_thread(conf);

    // The donor transaction is not needed anymore
    m_query_warning(conn, "COMMIT", "Failed to release the donor snapshot", NULL);

    if (!pop_or_cancel(conf->source_and_replica_status_queue))
      cancel_dump(conn, second_conn);
    g_async_queue_unref(conf->source_and_replica_status_queue);
  }
  else
  {
    // Get initial binlog position
    get_binlog_position(conn, &initial_source_log, &initial_source_pos, &initial_source_gtid);

    // Starting the chunk builder
    start_chunk_builder(conf);

    // Starting the workers threads
    start_working_thread(conf);
    if (!pop_or_cancel(conf->source_and_replica_status_queue))
      cancel_dump(conn, second_conn);
    g_async_queue_unref(conf->source_and_replica_status_queue);

    // Get initial binlog position again to determine backup consistency
    get_binlog_position(conn, &source_log, &source_pos, &source_gtid);
  }
  // SNAP_CLONE takes the coordinates from the snapshot itself and GTID mode
  // already synced the threads on binlog_snapshot_gtid_executed, so comparing
  // with the current binlog position does not tell anything about consistency
  if (sync_thread_lock_mode != SNAP_CLONE && sync_thread_lock_mode != GTID &&
      (g_strcmp0(source_log, initial_source_log) ||
          g_strcmp0(source_pos, initial_source_pos) ||
          g_strcmp0(source_gtid, initial_source_gtid)))
  {
    if (sync_thread_lock_mode == NO_LOCK)
    {
      g_warning("There are differences in the binlog position at the beginning of the backup and after syncing threads, so we cannot guarantee the backup to be consistent due to the use of NO_LOCK. Continues anyway, use SAFE_NO_LOCK otherwise.");
      trace("Backup will be inconsistent %s %s %d || %s %s %d || %s %s %d", source_log, initial_source_log, g_strcmp0(source_log, initial_source_log), source_pos, initial_source_pos, g_strcmp0(source_pos, initial_source_pos), source_gtid, initial_source_gtid, g_strcmp0(source_gtid, initial_source_gtid));
    }
    else if (sync_thread_lock_mode == SAFE_NO_LOCK)
    {
      trace("Backup will be inconsistent %s %s %d || %s %s %d || %s %s %d", source_log, initial_source_log, g_strcmp0(source_log, initial_source_log), source_pos, initial_source_pos, g_strcmp0(source_pos, initial_source_pos), source_gtid, initial_source_gtid, g_strcmp0(source_gtid, initial_source_gtid));
      m_error("There are differences in the binlog position at the beginning of the backup and after syncing threads, so we cannot guarantee the backup to be consistent. Stopping backup due to the use of SAFE_NO_LOCK.");
    }
    else
    {
      trace("Backup will be inconsistent %s %s %d || %s %s %d || %s %s %d", source_log, initial_source_log, g_strcmp0(source_log, initial_source_log), source_pos, initial_source_pos, g_strcmp0(source_pos, initial_source_pos), source_gtid, initial_source_gtid, g_strcmp0(source_gtid, initial_source_gtid));
      m_error("There are differences in the binlog position at the beginning of the backup and after syncing threads, so we cannot guarantee binlog position. Use a different --sync-thread-lock-mode");
    }
  }
  else
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Backup will be consistent",
          "EVENT", "backup_consistency",
          "PHASE", "startup",
          "STATUS", "finished",
          "CONSISTENT", "true",
          NULL);
    }
    else
    {
      g_message("Backup will be consistent");
    }
  }

  // IMPORTANT: At this point, all the threads are in sync

  if (trx_tables)
  {
    // Releasing locks as user instructed that all tables are transactional
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Transactions started, unlocking tables",
          "EVENT", "table_unlock",
          "PHASE", "startup",
          "STATUS", "finished",
          NULL);
    }
    else
    {
      g_message("Transactions started, unlocking tables");
    }
    if (release_global_write_lock_function)
      release_global_write_lock_function(conn);
    if (is_mysql_like() && replica_stopped)
      m_start_replica(conn);
  }

  // Every time a schema job is created a counter increases
  // Every time that a schema jobs is completed, the counter decreases
  // When the counter reaches to 0, it releases conf->db_ready
  if (machine_log_json_enabled())
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "Waiting database finish",
        "EVENT", "dump_phase",
        "PHASE", "wait_database_finish",
        "STATUS", "progress",
        NULL);
  }
  else
  {
    g_message("Waiting database finish");
  }
  if (!pop_or_cancel(conf->db_ready))
    cancel_dump(conn, second_conn);

  // At this point all schema jobs are completed

  g_list_free(no_updated_tables);

  // We let working threads know that initial_queue has been completed
  // sending them a JOB_SHUTDOWN job.
  for (n = 0; n < num_threads; n++)
  {
    struct job *j = g_new0(struct job, 1);
    j->type = JOB_SHUTDOWN;
    g_async_queue_push(conf->initial_queue, j);
  }

  for (n = 0; n < num_threads; n++)
  {
    g_async_queue_pop(conf->initial_completed_queue);
  }
  // at this point initial jobs has been completed
  // which means that all schema jobs has been created
  // we are able to send the JOB_SHUTDOWN to schema_queue
  if (machine_log_json_enabled())
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "Shutdown schema jobs",
        "EVENT", "dump_phase",
        "PHASE", "shutdown_schema_jobs",
        "STATUS", "started",
        NULL);
  }
  else
  {
    g_message("Shutdown schema jobs");
  }
  for (n = 0; n < num_threads; n++)
  {
    struct job *j = g_new0(struct job, 1);
    j->type = JOB_SHUTDOWN;
    g_async_queue_push(conf->schema_queue, j);
  }
  // In case that we are NOT exporting transactional table, we need to
  // build the lock table statement, at this stage, before
  // let workers to start dumping data. The non-transactional threads run it
  // on their own connections while the global lock is still held.
  // Each thread that dumps non-transactional tables reports on unlock_tables
  // once it is safe to release the global lock.
  guint unlock_tables_reports = num_threads;
  if (!trx_tables && !no_data)
  {
    build_lock_tables_statement(conf);
    if (start_non_transactional_threads(conf))
      unlock_tables_reports = num_non_transactional_threads;
  }
  // Allowing workers to start dumping Non-Transactional tables
  for (n = 0; n < num_threads; n++)
  {
    g_async_queue_push(conf->ready_non_transactional_queue, GINT_TO_POINTER(1));
  }

  // Releasing locks if possible
  if (sync_thread_lock_mode != NO_LOCK && sync_thread_lock_mode != SAFE_NO_LOCK && !trx_tables)
  {
    for (n = 0; n < unlock_tables_reports; n++)
    {
      g_async_queue_pop(conf->unlock_tables);
    }
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Non-InnoDB dump complete, releasing global locks",
          "EVENT", "global_lock",
          "PHASE", "shutdown",
          "STATUS", "started",
          NULL);
    }
    else
    {
      g_message("Non-InnoDB dump complete, releasing global locks");
    }
    if (release_global_write_lock_function)
      release_global_write_lock_function(conn);
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Global locks released",
          "EVENT", "global_lock",
          "PHASE", "shutdown",
          "STATUS", "finished",
          NULL);
    }
    else
    {
      g_message("Global locks released");
    }
  }

  // At this point, we can start the replica if it was stopped
  if (is_mysql_like() && replica_stopped)
    m_start_replica(conn);

  // All the jobs related to post data has been created and enquequed
  // so, we can send the JOB_SHUTDOWN
  for (n = 0; n < num_threads; n++)
  {
    struct job *j = g_new0(struct job, 1);
    j->type = JOB_SHUTDOWN;
    g_async_queue_push(conf->post_data_queue, j);
  }
  // At this point the main process, needs to wait the working threads to finish
  wait_working_thread_to_finish();

  // Backup is done
  // Starting to finalize it
  finalize_working_thread();
  finalize_chunk();
  finalize_write();

  // Releasing DDL lock if possible
  if (release_ddl_lock_function != NULL)
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Releasing DDL lock",
          "EVENT", "ddl_lock",
          "PHASE", "shutdown",
          "STATUS", "finished",
          NULL);
    }
    else
    {
      g_message("Releasing DDL lock");
    }
    release_ddl_lock_function(second_conn);
  }

  if (machine_log_json_enabled())
  {
    gchar *initial_q = g_strdup_printf("%d", g_async_queue_length(conf->initial_queue));
    gchar *schema_q = g_strdup_printf("%d", g_async_queue_length(conf->schema_queue));
    gchar *non_trx_q = g_strdup_printf("%d", g_async_queue_length(conf->non_transactional.queue) + g_async_queue_length(conf->non_transactional.defer));
    gchar *trx_q = g_strdup_printf("%d", g_async_queue_length(conf->transactional.queue) + g_async_queue_length(conf->transactional.defer));
    gchar *post_q = g_strdup_printf("%d", g_async_queue_length(conf->post_data_queue));
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "Queue count",
        "EVENT", "queue_counts",
        "PHASE", "shutdown",
        "STATUS", "finished",
        "INITIAL_QUEUE", initial_q,
        "SCHEMA_QUEUE", schema_q,
        "NON_TRANSACTIONAL_QUEUE", non_trx_q,
        "TRANSACTIONAL_QUEUE", trx_q,
        "POST_DATA_QUEUE", post_q,
        NULL);
    g_free(initial_q);
    g_free(schema_q);
    g_free(non_trx_q);
    g_free(trx_q);
    g_free(post_q);
  }
  else
  {
    g_message("Queue count: %d %d %d %d %d", g_async_queue_length(conf->initial_queue),
        g_async_queue_length(conf->schema_queue),
        g_async_queue_length(conf->non_transactional.queue) + g_async_queue_length(conf->non_transactional.defer),
        g_async_queue_length(conf->transactional.queue) + g_async_queue_length(conf->transactional.defer),
        g_async_queue_length(conf->post_data_queue));
  }

  // Closing main connection
  if (conn != second_conn)
    mysql_close(second_conn);
  execute_gstring(main_connection, set_global_back);
  mysql_close(conn);
  if (machine_log_json_enabled())
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "Main connection closed",
        "EVENT", "connection",
        "PHASE", "shutdown",
        "STATUS", "finished",
        NULL);
  }
  else
  {
    g_message("Main connection closed");
  }

  // There are scenarios where we need to wait files to flush to disk
  wait_close_files();
  dump_summary_set_tables(g_hash_table_size(all_dbts));

  GList *keys = g_hash_table_get_keys(all_dbts);
  // Skip sorting when --skip-metadata-sorting is specified
  // Sorting 250K keys takes O(n*log(n)) = ~4.5M comparisons
  if (!skip_metadata_sorting)
  {
    keys = g_list_sort(keys, key_strcmp);
  }
  for (GList *it = keys; it; it = g_list_next(it))
  {
    dbt = (struct db_table *)g_hash_table_lookup(all_dbts, it->data);
    g_assert(dbt);
    print_dbt_on_metadata(mdfile, dbt);
  }
  if (skip_metadata_sorting)
  {
    write_database_on_disk_unsorted(mdfile);
  }
  else
  {
    write_database_on_disk(mdfile);
  }
  g_list_free(table_schemas);
  table_schemas = NULL;
  // Before the queues the PMM metrics read are freed.
  stop_pmm_thread();
  g_async_queue_unref(conf->transactional.defer);
  conf->transactional.defer = NULL;
  g_async_queue_unref(conf->transactional.queue);
  conf->transactional.queue = NULL;
  g_async_queue_unref(conf->non_transactional.defer);
  conf->non_transactional.defer = NULL;
  g_async_queue_unref(conf->non_transactional.queue);
  conf->non_transactional.queue = NULL;
  g_async_queue_unref(conf->unlock_tables);
  conf->unlock_tables = NULL;
  g_async_queue_unref(conf->ready);
  conf->ready = NULL;
  g_async_queue_unref(conf->schema_queue);
  conf->schema_queue = NULL;
  g_async_queue_unref(conf->initial_queue);
  conf->initial_queue = NULL;
  g_async_queue_unref(conf->post_data_queue);
  conf->post_data_queue = NULL;

  g_async_queue_unref(conf->ready_non_transactional_queue);
  conf->ready_non_transactional_queue = NULL;

  fprintf(mdfile, "[config]\nmax-statement-size = %" G_GUINT64_FORMAT "\n", max_statement_size);
  fprintf(mdfile, "num-sequences = %d\n", num_sequences);

  datetime = g_date_time_new_now_local();
  datetimestr = g_date_time_format(datetime, "\%Y-\%m-\%d \%H:\%M:\%S");
  g_date_time_unref(datetime);
  fprintf(mdfile, "# Finished dump at: %s\n", datetimestr);
  dump_summary_note_external_file_size(mdfile);
  fclose(mdfile);
  if (updated_since > 0)
  {
    dump_summary_note_external_file_size(nufile);
    fclose(nufile);
  }

  if (shutdown_triggered)
  {
    g_warning("Dump cancelled by signal; the dump is incomplete, leaving %s as it is", metadata_partial_filename);
    errors++;
  }
  else if (g_rename(metadata_partial_filename, metadata_filename))
    m_critical("We were not able to rename metadata file");

  if (stream)
  {
    if (!shutdown_triggered)
      stream_queue_push(NULL, g_strdup(metadata_filename));
    if (exec_command != NULL)
    {
      wait_exec_command_to_finish();
    }
    else
    {
      wait_stream_to_finish();
    }
    if (no_delete == FALSE && output_directory_str == NULL)
      if (g_rmdir(output_directory) != 0)
        g_critical("Backup directory not removed: %s", output_directory);
  }

  for (GList *it = keys; it; it = g_list_next(it))
  {
    dbt = (struct db_table *)g_hash_table_lookup(all_dbts, it->data);
    free_db_table(dbt);
  }
  g_list_free(keys);
  g_hash_table_unref(all_dbts);
  g_free(metadata_partial_filename);
  g_free(metadata_filename);
  if (machine_log_json)
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "dump finished",
        "EVENT", "dump_finished",
        "PHASE", "dump_finish",
        "STATUS", "finished",
        "FINISHED_AT", datetimestr,
        NULL);
  }
  else
  {
    g_message("Finished dump at: %s", datetimestr);
  }
  g_free(datetimestr);

  if (sthread != NULL)
    g_thread_unref(sthread);
  free_databases();

  if (disk_check_thread != NULL)
  {
    disk_limits = NULL;
  }

  g_string_free(set_session, TRUE);
  g_string_free(set_global, TRUE);
  g_string_free(set_global_back, TRUE);
  g_strfreev(db_items);

  //  g_hash_table_unref(conf_per_table.all_anonymized_function);
  //  g_hash_table_unref(conf_per_table.all_where_per_table);
  //  g_hash_table_unref(conf_per_table.all_limit_per_table);
  //  g_hash_table_unref(conf_per_table.all_num_threads_per_table);

  finalize_masquerade();

  g_async_queue_unref(conf->gtid_pos_checked);
  g_async_queue_unref(conf->are_all_threads_in_same_pos);
  g_async_queue_unref(conf->db_ready);
  g_rec_mutex_clear(ready_table_dump_mutex);
  //  g_source_remove(SIGINT);
  //  g_source_remove(SIGTERM);
  //  g_main_loop_quit(conf->loop);
  if (!daemon_mode && conf->loop)
    g_main_loop_unref(conf->loop);

  if (tables)
    g_strfreev(tables);

  free_regex();
  free_common();
}
