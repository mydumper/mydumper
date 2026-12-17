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

    Authors:        Andrew Hutchings, MariaDB Foundation (andrew at mariadb dot org)
                    David Ducos, Percona (david dot ducos at percona dot com)

*/

#define _LARGEFILE64_SOURCE
#define _FILE_OFFSET_BITS 64

#if defined MARIADB_CLIENT_VERSION_STR && !defined MYSQL_SERVER_VERSION
#define MYSQL_SERVER_VERSION MARIADB_CLIENT_VERSION_STR
#endif

#include <errno.h>
#include <glib/gstdio.h>
#include <locale.h>

#include "myloader/myloader.h"

#include "myloader/myloader_arguments.h"
#include "myloader/myloader_checkpoint.h"
#include "myloader/myloader_common.h"
#include "myloader/myloader_control_job.h"
#include "myloader/myloader_database.h"
#include "myloader/myloader_directory.h"
#include "myloader/myloader_global.h"
#include "myloader/myloader_pmm.h"
#include "myloader/myloader_process.h"
#include "myloader/myloader_process_file_type.h"
#include "myloader/myloader_process_filename.h"
#include "myloader/myloader_restore.h"
#include "myloader/myloader_restore_job.h"
#include "myloader/myloader_stream.h"
#include "myloader/myloader_table.h"
#include "myloader/myloader_worker_index.h"
#include "myloader/myloader_worker_loader.h"
#include "myloader/myloader_worker_loader_main.h"
#include "myloader/myloader_worker_post.h"
#include "myloader/myloader_worker_schema.h"
#include "logging.h"

gchar *input_directory = NULL;
gchar *directory = NULL;
gchar *source_db = NULL;

gboolean                    overwrite_tables = FALSE;
gboolean                    overwrite_unsafe = FALSE;
gboolean                    optimize_keys = TRUE;
enum encryption_option_mode encryption_option_mode = ENCRYPTION_OPTION_CONVERT;
gboolean                    optimize_keys_per_table = TRUE;
gboolean                    optimize_keys_all_tables = FALSE;
gboolean                    kill_at_once = FALSE;
gint                        enable_binlog = -1;
gboolean                    disable_redo_log = FALSE;
gboolean                    skip_create_table = FALSE;
gboolean                    skip_create_database = FALSE;
gboolean                    skip_create_view = FALSE;
gboolean                    skip_triggers = FALSE;
gboolean                    skip_constraints = FALSE;
gboolean                    skip_indexes = FALSE;
gboolean                    skip_post = FALSE;
gboolean                    skip_routines = FALSE;
gboolean                    skip_events = FALSE;
gboolean                    resume = FALSE;
gboolean                    stream = FALSE;
gboolean                    no_delete = FALSE;

guint commit_count = 1000;
guint rows = 0;
guint num_sequences = 0;
guint sequences = 0;
guint sequences_processed = 0;

GMutex sequences_mutex;

guint max_errors = 0;
guint max_threads_for_schema_creation = 0;
guint max_threads_for_index_creation = 0;
guint max_threads_for_post_creation = 1;
guint retry_count = 10;
guint retry_wait = 100;

struct restore_errors detailed_errors = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};

extern gboolean print_defaults;
extern gboolean show_config;
extern guint    errors;
extern guint    optimize_keys_batchsize;

extern guint   max_transaction_size;
extern guint64 max_statement_size;

extern gboolean dry_run;
extern gboolean shutdown_triggered;
extern gboolean local_infile;

extern GHashTable *database_hash;

extern GList *optimize_key_engines;

extern gchar *server_version_arg;
extern gchar *tables_skiplist_file;
extern gchar *tables_includelist_file;

const char DIRECTORY[] = "import";

// struct configuration_per_table conf_per_table = {NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL};
GHashTable *conf_per_table = NULL;
GString    *aws_session_commands = NULL;

GHashTable *myloader_initialize_hash_of_session_variables()
{
  GHashTable *_set_session_hash = initialize_hash_of_session_variables();
  if (commit_count > 1)
    set_session_hash_insert(_set_session_hash, "AUTOCOMMIT", g_strdup("0"));
  // #932: restores the ROW START and ROW END columns of the system-versioned
  // tables dumped with --system-versioning-history. The rows without them get
  // the current time, as without it.
  if (target_supports_insert_history())
    set_session_hash_insert(_set_session_hash, "SYSTEM_VERSIONING_INSERT_HISTORY", g_strdup("1"));
  return _set_session_hash;
}

// Decides the SQL_LOG_BIN of the restore connections. --enable-binlog
// overrides SQL_LOG_BIN in [myloader_session_variables]:
// - not used: SQL_LOG_BIN from the defaults file, or 0 if it does not set it
// - 0: SET SQL_LOG_BIN=0
// - 1: leave SQL_LOG_BIN untouched, which needs no privilege; fails when
//   @@SESSION.SQL_LOG_BIN is 0, as the binlog would not be written
// - 2: SET SQL_LOG_BIN=1, whatever @@SESSION.SQL_LOG_BIN is
static void set_sql_log_bin_in_session_hash(MYSQL *conn, GHashTable *set_session_hash)
{
  // TiDB has no sql_log_bin: setting it fails on every connection, and
  // every failed SET counts as an error that makes the restore exit 1.
  // On AWS, mysql.rds_disable_session_binlog() disables the binlog instead.
  if (source_control_command == AWS || get_product() == SERVER_TYPE_TIDB || get_product() == SERVER_TYPE_CLICKHOUSE)
  {
    g_hash_table_remove(set_session_hash, "SQL_LOG_BIN");
    return;
  }
  switch (enable_binlog)
  {
    case -1:
      if (!g_hash_table_contains(set_session_hash, "SQL_LOG_BIN"))
        set_session_hash_insert(set_session_hash, "SQL_LOG_BIN", g_strdup("0"));
      break;
    case 0:
      set_session_hash_insert(set_session_hash, "SQL_LOG_BIN", g_strdup("0"));
      break;
    case 1:
    {
      struct M_ROW *mr = m_store_result_single_row(conn, "SELECT @@SESSION.SQL_LOG_BIN", "Not able to read @@SESSION.SQL_LOG_BIN");
      if (mr->row && mr->row[0] && !g_strcmp0(mr->row[0], "0"))
        m_critical(
            "--enable-binlog=1 keeps SQL_LOG_BIN as it is, but @@SESSION.SQL_LOG_BIN is 0 and the restore would not be written to the binlog. "
            "Use --enable-binlog=2 to SET SQL_LOG_BIN=1, which needs privileges to change SQL_LOG_BIN");
      m_store_result_row_free(mr);
      g_hash_table_remove(set_session_hash, "SQL_LOG_BIN");
      break;
    }
    case 2:
      set_session_hash_insert(set_session_hash, "SQL_LOG_BIN", g_strdup("1"));
      break;
  }
}

/* Issue #886: ClickHouse, through its MySQL protocol port, runs only the
 * INSERT statements of the data files and the CREATE statements, which
 * myloader translates. It has no transactions, no session or global variable
 * of MySQL, no secondary indexes, triggers or routines, the views are in the
 * SQL of MySQL, and the checksums of MySQL can not be computed on it. */
static void configure_clickhouse_target()
{
  g_message(
      "Restoring into ClickHouse: the tables are created with ENGINE = MergeTree ORDER BY the primary key, "
      "without transactions, session and global variables, indexes, constraints, views, triggers, routines and checksums");
  commit_count = 1;
  optimize_keys = FALSE;
  optimize_keys_per_table = FALSE;
  optimize_keys_all_tables = FALSE;
  // The views are in the SQL of MySQL, which ClickHouse does not run
  skip_create_view = TRUE;
  skip_triggers = TRUE;
  skip_post = TRUE;
  checksum_mode = CHECKSUM_SKIP;
}

void execute_aws_session_setup(MYSQL *conn)
{
  if (source_control_command == AWS && enable_binlog <= 0)
  {
    if (!m_query_critical(conn, "CALL mysql.rds_disable_session_binlog()",
            "Failed to disable session binlog", NULL))
    {
      discard_mysql_output(conn);
    }
  }
}

static void normalize_aws_binlog_mode(void)
{
  if (source_control_command == AWS && enable_binlog > 0)
  {
    m_warning("Ignoring --enable-binlog because --source-control-command=AWS requires AWS session binlog control");
    enable_binlog = -1;
  }
}

/* Group Replication and Galera reject a transaction bigger than their limit, so
 * --max-transaction-size can not be bigger than it. A limit of 0 is unlimited. */
static void cap_transaction_size_to_server_limit(MYSQL *conn)
{
  const gchar *variables[] = {"group_replication_transaction_size_limit", "wsrep_max_ws_size"};
  for (guint i = 0; i < G_N_ELEMENTS(variables); i++)
  {
    gchar        *query = g_strdup_printf("SHOW GLOBAL VARIABLES LIKE '%s'", variables[i]);
    struct M_ROW *mr = m_store_result_row(conn, query, m_message, m_message, "Not able to read %s", variables[i]);
    if (mr->row && mr->row[1])
    {
      guint64 limit = g_ascii_strtoull(mr->row[1], NULL, 10) / 1024 / 1024;
      if (limit > 0 && limit < max_transaction_size)
      {
        g_message("Using --max-transaction-size=%" G_GUINT64_FORMAT " (MB) as %s is %s bytes", limit, variables[i], mr->row[1]);
        max_transaction_size = limit;
      }
    }
    m_store_result_row_free(mr);
    g_free(query);
  }
}

gchar *print_time(GTimeSpan timespan)
{
  GTimeSpan days = timespan / G_TIME_SPAN_DAY;
  GTimeSpan hours = (timespan - (days * G_TIME_SPAN_DAY)) / G_TIME_SPAN_HOUR;
  GTimeSpan minutes = (timespan - (days * G_TIME_SPAN_DAY) - (hours * G_TIME_SPAN_HOUR)) / G_TIME_SPAN_MINUTE;
  GTimeSpan seconds = (timespan - (days * G_TIME_SPAN_DAY) - (hours * G_TIME_SPAN_HOUR) - (minutes * G_TIME_SPAN_MINUTE)) / G_TIME_SPAN_SECOND;
  return g_strdup_printf("%" G_GINT64_FORMAT " %02" G_GINT64_FORMAT ":%02" G_GINT64_FORMAT ":%02" G_GINT64_FORMAT "", days, hours, minutes, seconds);
}

gint compare_by_time(gconstpointer a, gconstpointer b)
{
  return g_date_time_difference(((struct db_table *)a)->finish_time, ((struct db_table *)a)->start_data_time) >
         g_date_time_difference(((struct db_table *)b)->finish_time, ((struct db_table *)b)->start_data_time);
}

void initialize_directories()
{
  char *current_dir = g_get_current_dir();
  initialize_connection_socket_dir(current_dir);
  if (!input_directory)
  {
    if (stream)
    {
      GDateTime *datetime = g_date_time_new_now_local();
      char      *datetimestr;
      datetimestr = g_date_time_format(datetime, "\%Y\%m\%d-\%H\%M\%S");

      directory = g_strdup_printf("%s/%s-%s", current_dir, DIRECTORY, datetimestr);
      g_date_time_unref(datetime);
      g_free(datetimestr);
    }
    else
    {
      if (!help)
        m_critical("a directory needs to be specified, see --help\n");
    }
  }
  else
  {
    directory = g_str_has_prefix(input_directory, "/") ? input_directory : g_strdup_printf("%s/%s", current_dir, input_directory);
    if (stream)
    {
      if (g_file_test(input_directory, G_FILE_TEST_IS_DIR) && !no_stream)
        m_critical("Backup directory (-d) must not exist when --stream / --stream=TRADITIONAL");
    }
    else
    {
      if (!g_file_test(input_directory, G_FILE_TEST_IS_DIR))
        m_critical("the specified directory doesn't exists\n");
      char *p = g_strdup_printf("%s/metadata", directory);
      if (!g_file_test(p, G_FILE_TEST_EXISTS))
      {
        m_critical("the specified directory %s is not a mydumper backup as metadata file was not found in it", directory);
      }
    }
  }

  if (fifo_directory)
  {
    if (fifo_directory[0] != '/')
    {
      gchar *tmp_fifo_directory = fifo_directory;
      fifo_directory = g_strdup_printf("%s/%s", current_dir, tmp_fifo_directory);
    }
  }
  else
  {
    // Set fifo temporary director
    fifo_directory = build_tmp_dir_name();
  }

  if (load_data_tmp_directory)
  {
    if (fifo_directory[0] != '/')
    {
      gchar *tmp_load_data_tmp_directory = load_data_tmp_directory;
      load_data_tmp_directory = g_strdup_printf("%s/%s", current_dir, tmp_load_data_tmp_directory);
    }
  }
  else
  {
    load_data_tmp_directory = build_tmp_dir_name();
  }

  g_free(current_dir);
}

void show_dbt(void *_key, void *dbt, void *total)
{
  (void)dbt;
  (void)total;
  g_message("Table %s", (char *)_key);
  //  *((guint *)total)= 100;
  //  //    if (((struct db_table*)dbt)->schema_state >= CREATED)
  //  //        *((guint *)total)= *((guint *)total) + 1;
  //        //*((guint *)total) + 2+ ((struct db_table*)dbt)->schema_state >= CREATED /*ALL_DONE*/ ? 1 : 0;
}

static void print_defaults_arguments()
{
  print_connection_help();

  print_list("regex", regex_list, NULL);
  print_string("source-db", source_db);
  print_bool("skip-create-database", skip_create_database);
  print_bool("skip-create-table", skip_create_table);
  print_bool("skip-create-view", skip_create_view);
  print_bool("skip-triggers", skip_triggers);
  print_bool("skip-post", skip_post);
  print_bool("skip-routines", skip_routines);
  print_bool("skip-events", skip_events);
  print_bool("skip-constraints", skip_constraints);
  print_bool("skip-indexes", skip_indexes);
  print_bool("no-data", no_data);
  print_string("omit-from-file", tables_skiplist_file);
  print_string("include-from-file", tables_includelist_file);
  print_string("tables-list", tables_list);

  print_pmm_help();

  if (enable_binlog >= 0)
    print_int("enable-binlog", enable_binlog, FALSE);
  print_string("aws-session-command", aws_session_commands != NULL && aws_session_commands->len > 0 ? aws_session_commands->str : NULL);
  if (!optimize_keys)
  {
    print_string("optimize-keys", SKIP);
  }
  else if (optimize_keys_per_table)
  {
    print_string("optimize-keys", AFTER_IMPORT_PER_TABLE);
  }
  else if (optimize_keys_all_tables)
  {
    print_string("optimize-keys", AFTER_IMPORT_ALL_TABLES);
  }
  else
    print_string("optimize-keys", NULL);
  print_int("optimize-keys-batchsize", optimize_keys_batchsize, optimize_keys_batchsize == 0);
  print_bool("no-schemas", no_schemas);
  print_bool("disable-redo-log", disable_redo_log);
  print_string("checksum", checksum_str);
  print_string("encryption-option", encryption_option_mode == ENCRYPTION_OPTION_CONVERT ? NULL : encryption_option_mode_to_str(encryption_option_mode));
  print_bool("drop-database", drop_database);
  print_string("drop-table", purgemode2str(purge_mode));
  print_bool("overwrite-unsafe", overwrite_unsafe);
  print_int("retry-count", retry_count, FALSE);
  print_int("retry-wait", retry_wait, FALSE);
  print_bool("stream", stream);
  print_int("refresh-table-list-interval", refresh_table_list_interval, FALSE);
  print_bool("skip-table-sorting", skip_table_sorting);
  print_bool("set-gtid-purge", set_gtid_purge);
  print_int("num-sequences", num_sequences, num_sequences == 0);

  print_int("max-threads-per-table", max_threads_per_table, FALSE);
  print_int("idle-connection-log-threshold", idle_connection_log_threshold, FALSE);
  print_int("max-threads-for-index-creation", max_threads_for_index_creation, FALSE);
  print_int("max-threads-for-post-actions", max_threads_for_post_creation, FALSE);
  print_int("max-threads-for-schema-creation", max_threads_for_schema_creation, FALSE);
  print_string("exec-per-thread", exec_per_thread);
  print_string("exec-per-thread-extension", exec_per_thread_extension);

  print_int("rows", rows, rows == 0);
  print_bool("insert-ignore", insert_ignore);
  print_int("queries-per-transaction", commit_count, FALSE);
  print_int("max-statement-size", max_statement_size, max_statement_size == 0);
  print_int("max-transaction-size", max_transaction_size, FALSE);
  print_bool("append-if-not-exist", append_if_not_exist);
  print_string("set-names", set_names_in_conn_by_default);
  print_bool("skip-definer", skip_definer);
  print_string("replace-definer", replace_definer);
  print_list("ignore-set", ignore_set_list, NULL);

  print_checksum_help();

  print_string("quote-character", identifier_quote_character_str);
  print_bool("local-infile", local_infile);

  print_bool("help", help);
  print_string("directory", input_directory);
  print_string("logfile", logfile);
  print_string("fifodir", fifo_directory);
  print_string("load-data-tmp-directory", load_data_tmp_directory);
  print_string("database", target_db);
  print_bool("show-warnings", show_warnings);
  print_bool("resume", resume);
  print_bool("checkpoint-file", checkpoint);
  print_bool("kill-at-once", kill_at_once);
  print_bool("mysqldump", mysqldump);
  GList *source_data_list = NULL;
  if (source_data.exec_reset_replica)
    source_data_list = g_list_append(source_data_list, g_strdup("exec_reset_replica"));
  if (source_data.exec_change_source)
    source_data_list = g_list_append(source_data_list, g_strdup("exec_change_source"));
  if (source_data.exec_start_replica)
    source_data_list = g_list_append(source_data_list, g_strdup("exec_start_replica"));
  if (source_data.source_ssl)
    source_data_list = g_list_append(source_data_list, g_strdup("enable_ssl"));
  if (source_data.auto_position)
    source_data_list = g_list_append(source_data_list, g_strdup("use_auto_position"));
  if (source_data.exec_start_replica_until)
    source_data_list = g_list_append(source_data_list, g_strdup("exec_start_replica_until"));
  print_list("source-data", source_data_list, NULL);
  print_common();
  exit(EXIT_SUCCESS);
}

void print_errors()
{
  if (detailed_errors.tablespace_errors ||
      detailed_errors.schema_errors ||
      detailed_errors.data_errors ||
      detailed_errors.data_warnings ||
      detailed_errors.view_errors ||
      detailed_errors.sequence_errors ||
      detailed_errors.index_errors ||
      detailed_errors.trigger_errors ||
      detailed_errors.constraints_errors ||
      detailed_errors.routine_errors ||
      detailed_errors.event_errors ||
      detailed_errors.post_errors ||
      detailed_errors.skip_errors ||
      detailed_errors.retries)
    g_message(
        "Errors found:\n"
        "- Tablespace:\t%d\n"
        "- Schema:    \t%d\n"
        "- Data:      \t%d\n"
        "- View:      \t%d\n"
        "- Sequence:  \t%d\n"
        "- Index:     \t%d\n"
        "- Trigger:   \t%d\n"
        "- Constraint:\t%d\n"
        "- Routine:   \t%d\n"
        "- Event:     \t%d\n"
        "- Post:      \t%d\n"
        "Warnings found:\n"
        "- Data:\t%d\n"
        "- Skip Schema:\t%d\n"
        "Retries:\t%d",
        detailed_errors.tablespace_errors,
        detailed_errors.schema_errors,
        detailed_errors.data_errors,
        detailed_errors.view_errors,
        detailed_errors.sequence_errors,
        detailed_errors.index_errors,
        detailed_errors.trigger_errors,
        detailed_errors.constraints_errors,
        detailed_errors.routine_errors,
        detailed_errors.event_errors,
        detailed_errors.post_errors,
        detailed_errors.data_warnings,
        detailed_errors.skip_errors,
        detailed_errors.retries);
  if (get_ignored_errors())
    g_warning("Errors ignored by --ignore-errors: %u", get_ignored_errors());
}

int main(int argc, char *argv[])
{
  struct configuration conf = {NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, NULL};
  GError              *error = NULL;
  GOptionContext      *context;
  gint64               process_started_at = g_get_monotonic_time();
  gint                 exit_code = EXIT_SUCCESS;

  setlocale(LC_ALL, "");
  g_thread_init(NULL);
  set_thread_name("MNT");

  signal(SIGCHLD, SIG_IGN);

  context = load_contex_entries();

  gchar **tmpargv = g_strdupv(argv);
  int     tmpargc = argc;
  if (!g_option_context_parse(context, &tmpargc, &tmpargv, &error))
  {
    m_critical("option parsing failed: %s, try --help\n", error->message);
  }

  apply_debug_option();

  if (machine_log_json)
  {
    configure_log_output(debug ? 4U : verbose);
  }

  // Loading the defaults file:
  initialize_common_options(load_contex_entries, "myloader");
  normalize_aws_binlog_mode();

  g_strfreev(tmpargv);

  if (target_db == NULL && source_db != NULL)
  {
    target_db = g_strdup(source_db);
  }

  if (overwrite_unsafe)
    overwrite_tables = TRUE;

  // --skip-post is the same as --skip-routines --skip-events
  if (skip_post)
    skip_routines = skip_events = TRUE;
  else if (skip_routines && skip_events)
    skip_post = TRUE;

  if (num_non_transactional_threads_set)
    m_critical("--threads <non-transactional>:<transactional> is only supported by mydumper");
  check_num_threads();

  // Auto-scale schema/index threads based on --threads
  // Only auto-scale if user hasn't explicitly set these values (default is --threads)
  if (!max_threads_for_schema_creation || max_threads_for_schema_creation > num_threads)
  {
    max_threads_for_schema_creation = num_threads;
  }
  if (!max_threads_for_index_creation || max_threads_for_index_creation > num_threads)
  {
    max_threads_for_index_creation = num_threads;
  }

  initialize_set_names();

  apply_debug_option();

  if (help)
  {
    printf("%s", g_option_context_get_help(context, FALSE, NULL));
  }

  if (program_version)
  {
    print_version("myloader");
    if (!help)
      exit(EXIT_SUCCESS);
    printf("\n");
  }

  if (print_defaults)
    print_defaults_arguments();

  if (help)
    exit(EXIT_SUCCESS);

  set_verbose(verbose);

  print_removed_option_warnings();

  if (machine_log_json)
  {
    gchar *threads_text = g_strdup_printf("%u", num_threads);
    gchar *max_threads_text = g_strdup_printf("%u", max_threads_per_table);
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "effective restore configuration loaded",
        "EVENT", "process_config",
        "PHASE", "startup",
        "STATUS", "started",
        "MODE", "restore",
        "INPUT_DIRECTORY", input_directory != NULL ? input_directory : "",
        "THREADS", threads_text,
        "MAX_THREADS_PER_TABLE", max_threads_text,
        "STREAM", stream ? "true" : "false",
        "LOGFILE", logfile != NULL ? logfile : "",
        "SOURCE_DB", source_db != NULL ? source_db : "",
        "TARGET_DB", target_db != NULL ? target_db : "",
        NULL);
    g_free(threads_text);
    g_free(max_threads_text);
  }

  if (machine_log_json_enabled())
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "MyDumper restore version",
        "EVENT", "process_version",
        "PHASE", "startup",
        "STATUS", "started",
        "VERSION", VERSION,
        NULL);
  }
  else
  {
    g_message("MyDumper restore version: %s", VERSION);
  }

  if (machine_log_json_enabled())
  {
    gchar *threads_text = g_strdup_printf("%u", num_threads);
    gchar *max_threads_text = g_strdup_printf("%u", max_threads_per_table);
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "Using loader threads",
        "EVENT", "loader_threads",
        "PHASE", "startup",
        "STATUS", "started",
        "THREADS", threads_text,
        "MAX_THREADS_PER_TABLE", max_threads_text,
        NULL);
    g_free(max_threads_text);
    g_free(threads_text);
  }
  else if (num_threads > max_threads_per_table)
  {
    g_message("Using %u loader threads (%u per table)", num_threads, max_threads_per_table);
  }
  else
  {
    g_message("Using %u loader threads", num_threads);
  }

  // Starts modifying file in disk, creating objects and restore

  hide_password(argc, argv);
  ask_password();

  initialize_pmm();

  initialize_restore_job();
  initialize_directories();

  conf.context = context;

  initialize_restore();

  if (stream && !no_stream)
    create_dir(directory);
  create_dir(fifo_directory);
  create_dir(load_data_tmp_directory);

  g_message("Using %s as FIFO directory and %s as LOAD DATA temporary directory, please remove them if restoration fails", fifo_directory, load_data_tmp_directory);

  start_pmm_thread((void *)&conf);
  conf_per_table = g_hash_table_new(g_str_hash, g_str_equal);
  g_chdir(directory);

  initialize_table(&conf);
  initialize_database();
  initialize_common();
  initialize_connection(MYLOADER);
  initialize_regex(NULL);
  if (!kill_at_once)
  {
    m_thread_new("myloader_signal", signal_thread, &conf, "Signal thread could not be created");
  }
  initilize_checksum();

  MYSQL *conn;
  conn = mysql_init(NULL);
  m_connect(conn);
  // m_critical() and m_error() restore the global variables changed by
  // [myloader_global_variables] on it: the session that saved their values
  main_connection = conn;

  set_session = g_string_new(NULL);
  set_global = g_string_new(NULL);
  set_global_back = g_string_new(NULL);
  server_detect(conn);
  if (key_file)
    load_options_for_product_from_key_file(key_file, MYLOADER, get_major(), get_secondary(), get_revision());
  if (get_product() == SERVER_TYPE_CLICKHOUSE)
    configure_clickhouse_target();
  g_message_connection_details_once(conn);
  GHashTable *set_session_hash = myloader_initialize_hash_of_session_variables();
  GHashTable *set_global_hash = g_hash_table_new(g_str_hash, g_str_equal);
  if (key_file != NULL)
  {
    load_hash_of_all_variables_perproduct_from_key_file(key_file, set_global_hash, "myloader_global_variables");
    load_hash_of_all_variables_perproduct_from_key_file(key_file, set_session_hash, "myloader_session_variables");
  }
  set_sql_log_bin_in_session_hash(conn, set_session_hash);
  //	initialize_conf_per_table(&conf_per_table);
  //  conf_per_table=g_hash_table_new ( g_str_hash, g_str_equal );
  if (key_file != NULL)
    load_per_table_info_from_key_file(key_file, conf_per_table, NULL);
  if (g_hash_table_lookup(conf_per_table, OBJECT_TO_IMPORT))
    g_warning("%s is deprecated, use skip-create-table, skip-create-view, skip-triggers, skip-indexes, skip-constraints and no-data in the table section instead", OBJECT_TO_IMPORT);
  // The schema files are parsed before the variables are set on the server,
  // so the default engine is taken from the configuration first.
  if (get_product() != SERVER_TYPE_CLICKHOUSE)
    initialize_default_storage_engine(conn, set_global_hash);
  if (max_transaction_size == 0)
    m_critical("--max-transaction-size must be at least 1 (MB)");
  if (get_product() != SERVER_TYPE_CLICKHOUSE)
    cap_transaction_size_to_server_limit(conn);

  initialize_process(&conf, set_session_hash);

  if (show_config)
  {
    main_connection = NULL;
    mysql_close(conn);
    print_defaults_arguments();
  }

  // To here.
  conf.database_queue = g_async_queue_new();
  conf.table_queue = g_async_queue_new();
  conf.retry_queue = g_async_queue_new();
  conf.data_queue = g_async_queue_new();
  conf.post_table_queue = g_async_queue_new();
  conf.post_queue = g_async_queue_new();
  conf.ready_table_queue = g_async_queue_new();
  conf.view_queue = g_async_queue_new();
  conf.ready = g_async_queue_new();
  conf.pause_resume = g_async_queue_new();
  conf.table_list_mutex = g_mutex_new();
  //  conf.stream_queue = g_async_queue_new();
  conf.table_hash = g_hash_table_new(g_str_hash, g_str_equal);
  conf.table_hash_mutex = g_mutex_new();

  if (checkpoint)
  {
    if (g_file_test("resume", G_FILE_TEST_EXISTS))
      m_critical("A resume file was found: it can not be used with --checkpoint-file. Remove it to continue from the checkpoint file");
  }
  else if (g_file_test("resume", G_FILE_TEST_EXISTS))
  {
    if (!resume)
    {
      m_critical("Resume file found but --resume has not been provided");
    }
  }
  else
  {
    if (resume)
    {
      m_critical("Resume file not found");
    }
  }

  initialize_connection_pool();
  struct thread_data *t = g_new(struct thread_data, 1);
  initialize_thread_data(t, &conf, WAITING, 0, NULL);

  // Loads the tables from -T and files (--omit-from-file/--include-from-file) into
  // global variables: tables
  load_tables();

  /* TODO: if conf is singleton it must be accessed as global variable */
  initialize_worker_schema(&conf);
  initialize_worker_index(&conf);
  initialize_process_filename(&conf);

  if (stream)
  {
    if (resume && !checkpoint)
    {
      m_critical("We don't expect to find resume files in a stream scenario");
    }
    initialize_stream(&conf);
  }
  else
  {
    initialize_directory();
    m_thread_new("myloader_directory", (GThreadFunc)process_directory, &conf, "Directory thread could not be created");
  }

  if (!stream)
  {
    wait_directory_to_process_metadata();
  }
  else
  {
    wait_stream_to_process_metadata_header();
  }

  set_session_hash_insert(set_session_hash, "AUTOCOMMIT", g_strdup("1"));
  remove_ignore_set_session_from_hash(set_session_hash);
  refresh_set_session_from_hash(set_session, set_session_hash);
  refresh_set_global_from_hash(set_global, set_global_back, set_global_hash);
  if (get_product() == SERVER_TYPE_CLICKHOUSE)
  {
    g_string_set_size(set_session, 0);
    g_string_set_size(set_global, 0);
    g_string_set_size(set_global_back, 0);
  }
  execute_gstring(conn, set_session);
  execute_aws_session_setup(conn);
  if (aws_session_commands != NULL && aws_session_commands->len > 0)
    execute_gstring(conn, aws_session_commands);
  execute_gstring(conn, set_global);

  if (replication_statements->start_replica_until)
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Sending start replica until",
          "EVENT", "replication_command",
          "PHASE", "replication",
          "STATUS", "started",
          "COMMAND", "start_replica_until",
          NULL);
    }
    else
    {
      g_message("Sending start replica until");
    }
    execute_replication_commands(conn, replication_statements->start_replica_until->str, "start replica until");
  }

  checkpoint_initialize();
  start_connection_pool();
  if (disable_redo_log)
  {
    if ((get_major() > 8) || (get_major() == 8 && (get_secondary() > 0 || get_revision() > 20)))
    {
      if (machine_log_json_enabled())
      {
        machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
            "MESSAGE", "Disabling redologs",
            "EVENT", "redo_log",
            "PHASE", "startup",
            "STATUS", "started",
            "ACTION", "disable",
            NULL);
      }
      else
      {
        g_message("Disabling redologs");
      }
      m_query_critical(conn, "ALTER INSTANCE DISABLE INNODB REDO_LOG", "DISABLE INNODB REDO LOG failed");
    }
    else
    {
      m_error("Disabling redologs is not supported for version %d.%d.%d", get_major(), get_secondary(), get_revision());
    }
  }
  if (machine_log_json_enabled())
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "start_database",
        "EVENT", "restore_phase",
        "PHASE", "start_database",
        "STATUS", "started",
        NULL);
  }
  else
  {
    g_message("start_database");
  }
  start_database(t);
  if (machine_log_json_enabled())
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "start_worker_schema",
        "EVENT", "restore_phase",
        "PHASE", "start_worker_schema",
        "STATUS", "started",
        NULL);
  }
  else
  {
    g_message("start_worker_schema");
  }
  start_worker_schema();
  initialize_loader_threads(&conf);

  if (throttle_variable)
    m_thread_new("mon_thro", monitor_throttling_thread, NULL, "Monitor throttling thread could not be created");

  if (stream)
  {
    wait_stream_to_finish();
  }

  wait_schema_worker_to_finish(&conf);
  wait_worker_loader_main();
  enqueue_indexes_if_possible(&conf);
  create_index_shutdown_job();
  wait_index_worker_to_finish();
  initialize_post_loding_threads(&conf);
  create_post_shutdown_job(&conf);
  wait_post_worker_to_finish();
  // Every restore job is done: the connections are expected to be idle from now on.
  stop_idle_connection_monitor();
  checkpoint_finish(errors == 0 && !shutdown_triggered);
  //  wait_control_job();
  g_async_queue_unref(conf.ready);
  conf.ready = NULL;
  g_async_queue_unref(conf.data_queue);
  conf.data_queue = NULL;

  if (disable_redo_log)
    m_query_critical(conn, "ALTER INSTANCE ENABLE INNODB REDO_LOG", "ENABLE INNODB REDO LOG failed");
  trace("Starting checksums");
  gboolean checksum_ok = TRUE;
  if (machine_log_json)
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "checksum verification started",
        "EVENT", "checksum_run",
        "PHASE", "checksum",
        "STATUS", "started",
        "MODE", checksum_mode == CHECKSUM_FAIL ? "fail" : checksum_mode == CHECKSUM_WARN ? "warn"
                                                                                         : "skip",
        NULL);
  }
  GList           *tl = conf.table_list;
  struct db_table *dbt;
  while (tl != NULL)
  {
    dbt = tl->data;
    if (!machine_log_json_enabled())
    {
      g_message("DBT checksums: %s %s", dbt->database->target_database, dbt->source_table_name);
    }
    checksum_ok &= checksum_dbt(dbt->database->target_database, dbt->source_table_name, dbt->is_view, &dbt->checksum, conn);
    tl = tl->next;
  }
  trace("DBT checksums done");
  if (checksum_mode != CHECKSUM_SKIP)
  {
    GHashTableIter iter;
    gchar         *lkey;
    g_hash_table_iter_init(&iter, database_hash);
    struct database *d = NULL;
    while (g_hash_table_iter_next(&iter, (gpointer *)&lkey, (gpointer *)&d))
    {
      checksum_ok &= checksum_database(d->target_database, &d->checksum, conn);
    }
  }
  wait_restore_threads_to_close();

  if (!checksum_ok)
  {
    if (machine_log_json)
    {
      machine_log_event(G_LOG_DOMAIN,
          checksum_mode == CHECKSUM_WARN ? G_LOG_LEVEL_WARNING : G_LOG_LEVEL_CRITICAL,
          "MESSAGE", "checksum verification failed",
          "EVENT", "checksum_run",
          "PHASE", "checksum",
          "STATUS", "failed",
          "MODE", checksum_mode == CHECKSUM_FAIL ? "fail" : checksum_mode == CHECKSUM_WARN ? "warn"
                                                                                           : "skip",
          "RETRYABLE", "false",
          "FATAL", checksum_mode == CHECKSUM_FAIL ? "true" : "false",
          NULL);
    }
    if (checksum_mode == CHECKSUM_WARN)
      g_warning("Checksum failed");
    else
      g_error("Checksum failed");
  }
  else if (machine_log_json)
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "checksum verification finished",
        "EVENT", "checksum_run",
        "PHASE", "checksum",
        "STATUS", "finished",
        "MODE", checksum_mode == CHECKSUM_FAIL ? "fail" : checksum_mode == CHECKSUM_WARN ? "warn"
                                                                                         : "skip",
        NULL);
  }

  if (stream && no_delete == FALSE)
  {  //&& input_directory == NULL){
     //    m_remove(directory,"metadata");
     //    m_remove(directory, "metadata.header");
    if (g_rmdir(directory) < 0)
    {
      if (machine_log_json_enabled())
      {
        machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_WARNING,
            "MESSAGE", "Restore directory not removed",
            "EVENT", "cleanup_directory",
            "PHASE", "shutdown",
            "STATUS", "failed",
            "INPUT_DIRECTORY", directory,
            "FATAL", "false",
            "RETRYABLE", "false",
            NULL);
      }
      g_warning("Restore directory not removed: %s (%s)", directory, strerror(errno));
    }
  }

  if (replication_statements->reset_replica)
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Sending reset replica",
          "EVENT", "replication_command",
          "PHASE", "replication",
          "STATUS", "started",
          "COMMAND", "reset_replica",
          NULL);
    }
    else
    {
      g_message("Sending reset replica");
    }
    execute_replication_commands(conn, replication_statements->reset_replica->str, "reset replica");
  }

  if (replication_statements->change_replication_source)
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Sending change replication source",
          "EVENT", "replication_command",
          "PHASE", "replication",
          "STATUS", "started",
          "COMMAND", "change_replication_source",
          NULL);
    }
    else
    {
      g_message("Sending change replication source");
    }
    execute_replication_commands(conn, replication_statements->change_replication_source->str, "change replication source");
  }

  if (replication_statements->gtid_purge)
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Sending GTID Purge",
          "EVENT", "replication_command",
          "PHASE", "replication",
          "STATUS", "started",
          "COMMAND", "gtid_purge",
          NULL);
    }
    else
    {
      g_message("Sending GTID Purge");
    }
    execute_replication_commands(conn, replication_statements->gtid_purge->str, "GTID Purge");
  }

  if (replication_statements->start_replica)
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Sending start replica",
          "EVENT", "replication_command",
          "PHASE", "replication",
          "STATUS", "started",
          "COMMAND", "start_replica",
          NULL);
    }
    else
    {
      g_message("Sending start replica");
    }
    execute_replication_commands(conn, replication_statements->start_replica->str, "start replica");
  }
  g_async_queue_unref(conf.database_queue);
  g_async_queue_unref(conf.table_queue);
  g_async_queue_unref(conf.retry_queue);
  g_async_queue_unref(conf.pause_resume);
  g_async_queue_unref(conf.post_table_queue);
  g_async_queue_unref(conf.post_queue);
  free_hash(set_session_hash);
  g_hash_table_remove_all(set_session_hash);
  g_hash_table_unref(set_session_hash);
  execute_gstring(conn, set_global_back);
  if (aws_session_commands != NULL)
    g_string_free(aws_session_commands, TRUE);
  main_connection = NULL;
  mysql_close(conn);
  mysql_thread_end();
  mysql_library_end();
  gchar  *summary_input_directory = directory != NULL ? g_strdup(directory) : g_strdup("");
  guint   summary_tables = g_hash_table_size(conf.table_hash);
  guint   summary_files = myloader_summary_get_files();
  guint64 summary_bytes = myloader_summary_get_bytes();
  guint64 summary_warnings = (guint64)machine_log_warning_count_get() + (guint64)detailed_errors.data_warnings;
  guint   summary_retries = detailed_errors.retries;
  guint   summary_skipped = detailed_errors.skip_errors;
  g_free(directory);
  free_loader_threads();

  stop_pmm_thread();

  //  g_hash_table_foreach(conf.table_hash,&show_dbt, NULL);
  free_table_hash(conf.table_hash);
  g_hash_table_remove_all(conf.table_hash);
  g_hash_table_unref(conf.table_hash);
  g_list_free_full(conf.checksum_list, g_free);

  free_set_names();
  print_errors();

  stop_signal_thread();

  /*
    GList * tl=g_list_sort(conf.table_list, compare_by_time);
    g_message("Import timings:");
    g_message("Data      \t| Index    \t| Total   \t| Table");
    while (tl != NULL){
      struct db_table * dbt=tl->data;
      GTimeSpan diff1=g_date_time_difference(dbt->start_index_time,dbt->start_time);
      GTimeSpan diff2=g_date_time_difference(dbt->finish_time,dbt->start_index_time);
      g_message("%s\t| %s\t| %s\t| `%s`.`%s`",print_time(diff1),print_time(diff2),print_time(diff1+diff2),dbt->target_database,dbt->source_table_name);
      tl=tl->next;
    }
  */

  if (key_file)
    g_key_file_free(key_file);
  g_remove(fifo_directory);
  g_remove(load_data_tmp_directory);
  exit_code = errors ? EXIT_FAILURE : EXIT_SUCCESS;
  if (machine_log_json)
  {
    gchar *duration_ms = g_strdup_printf("%" G_GINT64_FORMAT,
        (g_get_monotonic_time() - process_started_at) / 1000);
    gchar *errors_text = g_strdup_printf("%u", errors);
    gchar *warnings_text = g_strdup_printf("%" G_GUINT64_FORMAT, summary_warnings);
    gchar *tables_text = g_strdup_printf("%u", summary_tables);
    gchar *files_text = g_strdup_printf("%u", summary_files);
    gchar *bytes_text = g_strdup_printf("%" G_GUINT64_FORMAT, summary_bytes);
    gchar *retries_text = g_strdup_printf("%u", summary_retries);
    gchar *skipped_text = g_strdup_printf("%u", summary_skipped);
    gchar *exit_code_text = g_strdup_printf("%d", exit_code);
    gchar *ignored_errors_text = g_strdup_printf("%u", get_ignored_errors());
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "restore completed",
        "EVENT", "restore_completed",
        "PHASE", "restore_finish",
        "STATUS", "finished",
        "MODE", "restore",
        "INPUT_DIRECTORY", summary_input_directory,
        "DURATION_MS", duration_ms,
        "TABLES", tables_text,
        "FILES", files_text,
        "BYTES", bytes_text,
        "ERRORS", errors_text,
        "IGNORED_ERRORS", ignored_errors_text,
        "WARNINGS", warnings_text,
        "RETRIES", retries_text,
        "SKIPPED", skipped_text,
        "EXIT_CODE", exit_code_text,
        NULL);
    g_free(ignored_errors_text);
    g_free(duration_ms);
    g_free(errors_text);
    g_free(warnings_text);
    g_free(tables_text);
    g_free(files_text);
    g_free(bytes_text);
    g_free(retries_text);
    g_free(skipped_text);
    g_free(exit_code_text);
  }
  else
  {
    g_message("Restore completed");
  }
  g_free(summary_input_directory);

  if (logoutfile)
  {
    fclose(logoutfile);
  }

  return exit_code;
}
