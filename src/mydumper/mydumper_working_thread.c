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

#include <glib/gstdio.h>
#include <mysql.h>

#include "mydumper/mydumper_working_thread.h"

#include "mydumper/mydumper.h"
#include "mydumper/mydumper_arguments.h"
#include "mydumper/mydumper_chunks.h"
#include "mydumper/mydumper_common.h"
#include "mydumper/mydumper_create_jobs.h"
#include "mydumper/mydumper_database.h"
#include "mydumper/mydumper_file_handler.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_jobs.h"
#include "mydumper/mydumper_start_dump.h"
#include "mydumper/mydumper_stream.h"
#include "mydumper/mydumper_table.h"

/* Program options */
gboolean order_by_primary_key = FALSE;
gboolean use_savepoints = FALSE;
gchar   *ignore_engines_str = NULL;
int      skip_tz = 0;
gboolean dump_events = FALSE;
gboolean dump_routines = FALSE;
gboolean no_dump_views = FALSE;
gboolean views_as_tables = FALSE;
gboolean no_dump_sequences = FALSE;
gboolean exit_if_broken_table_found = FALSE;
gboolean use_information_schema = FALSE;
int      build_empty_files = 0;

// Shared variables
gint          database_counter = 0;
struct MList *transactional_table = NULL;
struct MList *non_transactional_table = NULL;
guint64       min_chunk_step_size = 0;
guint64       starting_chunk_step_size = 0;
guint64       max_chunk_step_size = 0;
gchar        *exec_per_thread = NULL;
const gchar  *exec_per_thread_extension = NULL;
gchar       **exec_per_thread_cmd = NULL;
guint         num_sequences = 0;
char        **ignore_engines = NULL;
extern gchar *initial_source_log;
extern gchar *initial_source_pos;
extern gchar *initial_source_gtid;

// Static
static GMutex             *init_mutex = NULL;
static gchar              *binlog_snapshot_gtid_executed = NULL;
static int                 sync_wait = -1;
static GMutex             *table_schemas_mutex = NULL;
static GMutex             *trigger_schemas_mutex = NULL;
static GMutex             *view_schemas_mutex = NULL;
static const guint         tablecol = 0;
static GThread           **threads = NULL;
static struct thread_data *thread_data;
static gulong              snapshot_cloning_session_id = 0;
// Threads that lock and dump the non-transactional tables, see start_non_transactional_threads()
static GThread           **non_transactional_threads = NULL;
static struct thread_data *non_transactional_thread_data = NULL;
static gboolean            non_transactional_threads_started = FALSE;
static gchar              *start_transaction_with_snapshot_cloning = NULL;

static void emit_dump_thread_event(GLogLevelFlags level, const gchar *message, const gchar *event, const gchar *phase, const gchar *status, guint thread_id, const gchar *db, const gchar *table)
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
      "FATAL", (level & (G_LOG_LEVEL_ERROR | G_LOG_LEVEL_CRITICAL)) != 0U ? "true" : "false",
      NULL);
  g_free(thread_id_text);
}

static void  dump_database_thread(MYSQL *, struct database *);
static void *working_thread(struct thread_data *td);

void initialize_working_thread()
{
  database_counter = 0;

  if (max_chunk_step_size > G_MAXUINT64 / num_threads)
  {
    max_chunk_step_size = G_MAXUINT64 / num_threads;
    m_error("This should not happen");
  }

  transactional_table = g_new(struct MList, 1);
  non_transactional_table = g_new(struct MList, 1);
  transactional_table->list = NULL;
  non_transactional_table->list = NULL;
  transactional_table->count = 0;
  non_transactional_table->count = 0;
  non_transactional_table->mutex = g_mutex_new();
  transactional_table->mutex = g_mutex_new();

  view_schemas_mutex = g_mutex_new();
  table_schemas_mutex = g_mutex_new();
  trigger_schemas_mutex = g_mutex_new();
  init_mutex = g_mutex_new();
  binlog_snapshot_gtid_executed = NULL;

  /* Give ourselves an array of engines to ignore */
  if (ignore_engines_str)
    ignore_engines = g_strsplit(ignore_engines_str, ",", 0);

  initialize_file_handler();

  initialize_jobs();
  initialize_chunk();
}

static void initialize_thread_data(struct thread_data *td, struct configuration *conf, guint thread_id, gboolean is_non_transactional)
{
  td->conf = conf;
  td->thread_id = thread_id;
  td->is_non_transactional = is_non_transactional;
  td->thrconn = NULL;
  td->binlog_snapshot_gtid_executed = NULL;
  td->pause_resume_mutex = NULL;
  td->savepoint = FALSE;
  td->local_row_count = 0;
  td->local_row_count_dbt = NULL;
  td->thread_data_buffers.statement = g_string_sized_new(2 * statement_size);
  td->thread_data_buffers.row = g_string_sized_new(statement_size);
  td->thread_data_buffers.column = g_string_sized_new(statement_size);
  td->thread_data_buffers.escaped = g_string_sized_new(statement_size);
  td->thread_data_buffers.target_column = td->thread_data_buffers.column;
  td->thread_data_buffers.column_mask = g_string_sized_new(statement_size);
}

void start_working_thread(struct configuration *conf)
{
  guint n;
  threads = g_new(GThread *, num_threads);
  thread_data =
      g_new(struct thread_data, num_threads);
  if (machine_log_json)
  {
    gchar *thread_count = g_strdup_printf("%u", num_threads);
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "creating dump workers",
        "EVENT", "dump_workers_create",
        "PHASE", "dump_init",
        "STATUS", "started",
        "THREADS", thread_count,
        NULL);
    g_free(thread_count);
  }
  else
  {
    g_message("Creating workers");
  }
  for (n = 0; n < num_threads; n++)
  {
    initialize_thread_data(&thread_data[n], conf, n + 1, FALSE);
    threads[n] =
        m_thread_new("data", (GThreadFunc)working_thread, &thread_data[n], "Data thread could not be created");
  }

  if (sync_thread_lock_mode == GTID)
  {
    gchar   *_binlog_snapshot_gtid_executed = NULL;
    gboolean binlog_snapshot_gtid_executed_status_local = FALSE;
    guint    start_transaction_retry = 0;
    while (!binlog_snapshot_gtid_executed_status_local && start_transaction_retry < MAX_START_TRANSACTION_RETRIES)
    {
      binlog_snapshot_gtid_executed_status_local = TRUE;
      for (n = 0; n < num_threads; n++)
      {
        g_async_queue_pop(conf->gtid_pos_checked);
      }
      _binlog_snapshot_gtid_executed = remove_new_line(g_strdup(thread_data[0].binlog_snapshot_gtid_executed));
      for (n = 1; n < num_threads; n++)
      {
        binlog_snapshot_gtid_executed_status_local = binlog_snapshot_gtid_executed_status_local && g_strcmp0(thread_data[n].binlog_snapshot_gtid_executed, _binlog_snapshot_gtid_executed) == 0;
      }
      if (g_strcmp0(initial_source_gtid, _binlog_snapshot_gtid_executed))
      {
        if (!start_transaction_retry)
          g_warning("Binlog position and GTID are not consistent. You can only trust in the GTID position, removing binlog position information.");
        g_free(initial_source_gtid);
        initial_source_gtid = _binlog_snapshot_gtid_executed;
        g_free(initial_source_log);
        initial_source_log = NULL;
        g_free(initial_source_pos);
        initial_source_pos = NULL;
      }
      for (n = 0; n < num_threads; n++)
      {
        g_async_queue_push(conf->are_all_threads_in_same_pos, binlog_snapshot_gtid_executed_status_local ? GINT_TO_POINTER(1) : GINT_TO_POINTER(2));
      }
      start_transaction_retry++;
      if (!binlog_snapshot_gtid_executed_status_local &&
          start_transaction_retry < MAX_START_TRANSACTION_RETRIES)
      {
        dump_summary_note_retry();
      }
    }
  }

  for (n = 0; n < num_threads; n++)
  {
    g_async_queue_pop(conf->ready);
  }
}

void wait_working_thread_to_finish()
{
  guint n;
  if (machine_log_json)
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "waiting dump workers to complete",
        "EVENT", "dump_workers_wait",
        "PHASE", "dump_finalize",
        "STATUS", "progress",
        NULL);
  }
  else
  {
    g_message("Waiting threads to complete");
  }
  for (n = 0; n < num_threads; n++)
  {
    g_thread_join(threads[n]);
  }
  if (non_transactional_threads_started)
    for (n = 0; n < num_non_transactional_threads; n++)
      g_thread_join(non_transactional_threads[n]);
}

void finalize_working_thread()
{
  g_mutex_free(view_schemas_mutex);
  g_mutex_free(table_schemas_mutex);
  g_mutex_free(trigger_schemas_mutex);
  g_mutex_free(init_mutex);
  if (binlog_snapshot_gtid_executed != NULL)
    g_free(binlog_snapshot_gtid_executed);

  g_free(thread_data);
  g_free(threads);
  g_free(non_transactional_thread_data);
  g_free(non_transactional_threads);
  finalize_table();
}

void thd_JOB_DUMP_ALL_DATABASES(struct thread_data *td, struct job *job)
{
  // TODO: This should be in a job as needs to be done by a thread.
  MYSQL_RES *databases;
  MYSQL_ROW  row;
  databases = m_store_result(td->thrconn, "SHOW DATABASES", m_critical, "Unable to list databases", NULL);

  while ((row = mysql_fetch_row(databases)))
  {
    if (!strcasecmp(row[0], "information_schema") ||
        !strcasecmp(row[0], "performance_schema") ||
        !strcasecmp(row[0], "data_dictionary") ||
        // TiDB: virtual tables over Prometheus/PD metrics, not data
        (get_product() == SERVER_TYPE_TIDB && !strcasecmp(row[0], "metrics_schema")) ||
        (check_skiplist(row[0], NULL)))
      continue;
    struct database *db_tmp = get_database(td->thrconn, row[0], !no_schemas && (eval_regex(row[0], NULL)));
    /*    if (get_database(td->thrconn,row[0],&db_tmp) && !no_schemas && (eval_regex(row[0], NULL))){
          g_mutex_lock(db_tmp->ad_mutex);
          if (!db_tmp->already_dumped){
            create_job_to_dump_schema(db_tmp, td->conf);
            db_tmp->already_dumped=TRUE;
          }
          g_mutex_unlock(db_tmp->ad_mutex);
        }*/
    create_job_to_dump_database(db_tmp);
  }
  if (g_atomic_int_dec_and_test(&database_counter))
  {
    //    g_rec_mutex_unlock(ready_database_dump_mutex);
    g_async_queue_push(td->conf->db_ready, GINT_TO_POINTER(1));
  }
  mysql_free_result(databases);
  g_free(job);
}

void thd_JOB_DUMP_DATABASE(struct thread_data *td, struct job *job)
{
  struct dump_database_job *ddj = (struct dump_database_job *)job->job_data;
  if (machine_log_json_enabled())
  {
    emit_dump_thread_event(G_LOG_LEVEL_MESSAGE, "dumping database information",
        "dump_database", "create_database_jobs", "started",
        td->thread_id, ddj->database->source_database, NULL);
  }
  else
  {
    g_message("Thread %d: dumping db information for `%s`", td->thread_id,
        ddj->database->source_database);
  }
  dump_database_thread(td->thrconn, ddj->database);
  g_free(ddj);
  g_free(job);
  if (g_atomic_int_dec_and_test(&database_counter))
  {
    g_async_queue_push(td->conf->db_ready, GINT_TO_POINTER(1));
    //    g_rec_mutex_unlock(ready_database_dump_mutex);
  }
}

static void get_table_info_to_process_from_list(MYSQL *conn, struct configuration *conf, gchar **table_list)
{
  gchar **dt = NULL;
  char   *query = NULL;
  guint   x;

  for (x = 0; table_list[x] != NULL; x++)
  {
    dt = g_strsplit(table_list[x], ".", 0);

    query = build_show_table_status_query(dt[0], dt[1]);
    MYSQL_RES *result = m_store_result(conn, query, m_critical, "Error showing table status on: %s - Could not execute query", dt[0]);
    g_free(query);

    if (!result)
    {
      return;
    }

    guint ecol = -1, ccol = -1, collcol = -1, rowscol = 0;
    determine_show_table_status_columns(result, &ecol, &ccol, &collcol, &rowscol);
    struct database *database = get_database(conn, dt[0], TRUE);
    /*    if (get_database(conn, dt[0], &database)){
          if (!database->already_dumped){
            g_mutex_lock(database->ad_mutex);
            if (!database->already_dumped){
              create_job_to_dump_schema(database, conf);
              database->already_dumped=TRUE;
            }
            g_mutex_unlock(database->ad_mutex);
    //        g_async_queue_push(conf->ready_database_dump, GINT_TO_POINTER(1));
          }
        }*/

    MYSQL_ROW row;
    while ((row = mysql_fetch_row(result)))
    {
      int is_view = 0;
      int is_sequence = 0;

      if ((get_product() == SERVER_TYPE_MYSQL ||
              get_product() == SERVER_TYPE_MARIADB ||
              get_product() == SERVER_TYPE_DOLT || use_information_schema) &&
          (row[ecol] == NULL) &&
          (row[ccol] == NULL || !strcmp(row[ccol], "VIEW")))
        is_view = 1;

      if ((get_product() == SERVER_TYPE_MARIADB) &&
          (row[ccol] == NULL || !strcmp(row[ccol], "SEQUENCE")))
      {
        is_sequence = 1;

        g_atomic_int_inc(&num_sequences);
      }

      /* Checks skip list on 'database.table' string */
      if (check_skiplist(database->source_database, row[0]))
        continue;

      /* Special tables */
      if (is_mysql_special_tables(database->source_database, row[0]))
      {
        continue;
      }

      /* Checks PCRE expressions on 'database.table' string */
      if (!eval_regex(database->source_database, row[0]))
        continue;

      create_job_to_dump_table(is_view, is_sequence, database, g_strdup(row[tablecol]), g_strdup(row[collcol]), g_strdup(row[ecol]));
    }
    mysql_free_result(result);
    g_strfreev(dt);
  }

  if (g_atomic_int_dec_and_test(&database_counter))
  {
    g_async_queue_push(conf->db_ready, GINT_TO_POINTER(1));
    //    g_rec_mutex_unlock(ready_database_dump_mutex);
  }
}

void thd_JOB_DUMP_TABLE_LIST(struct thread_data *td, struct job *job)
{
  struct dump_table_list_job *dtlj = (struct dump_table_list_job *)job->job_data;
  get_table_info_to_process_from_list(td->thrconn, td->conf, dtlj->table_list);
  g_free(dtlj);
}

union chunk_step *new_partition_step(gchar *partition)
{
  union chunk_step *cs = g_new0(union chunk_step, 1);
  (void)partition;
  //  cs->partition_step.partition = g_strdup(partition);
  return cs;
}

void m_async_queue_push_conservative(GAsyncQueue *queue, struct job *element)
{
  // Each job weights 500 bytes aprox.
  // if we reach to 200k of jobs, which is 100MB of RAM, we are going to wait 5 seconds
  // which is not too much considering that it will impossible to proccess 200k of jobs
  // in 5 seconds.
  // I don't think that we need to this values as parameters, unless that a user needs to
  // set hundreds of threads
  while (g_async_queue_length(queue) > 200000)
  {
    emit_dump_thread_event(G_LOG_LEVEL_WARNING, "pausing job creation because queue is too large",
        "dump_queue", "job_creation", "paused",
        0, NULL, NULL);
    g_warning("Too many jobs in the queue. We are pausing the jobs creation for 5 seconds.");
    sleep(5);
  }
  g_async_queue_push(queue, element);
}

void thd_JOB_DUMP(struct thread_data *td, struct job *job)
{
  struct table_job *tj = (struct table_job *)job->job_data;
  tj->td = td;

  tj->chunk_step_item->chunk_functions.process(tj, tj->chunk_step_item);
  g_mutex_lock(tj->dbt->chunks_mutex);
  tj->dbt->current_threads_running--;
  g_mutex_unlock(tj->dbt->chunks_mutex);

  free_table_job(tj);
  g_free(job);
}

void initialize_thread(struct thread_data *td)
{
  m_connect(td->thrconn);
  if (machine_log_json_enabled())
  {
    gchar *thread_id = g_strdup_printf("%u", td->thread_id);
    gchar *connection_id = g_strdup_printf("%lu", mysql_thread_id(td->thrconn));
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "dump thread connected",
        "EVENT", "dump_connection",
        "PHASE", "startup",
        "STATUS", "started",
        "THREAD_ID", thread_id,
        "CONNECTION_ID", connection_id,
        NULL);
    g_free(thread_id);
    g_free(connection_id);
  }
  else
  {
    g_message("Thread %d: connected using MySQL connection ID %lu",
        td->thread_id, mysql_thread_id(td->thrconn));
  }
}

static void initialize_consistent_snapshot(struct thread_data *td)
{
  gchar *query = NULL;
  if (sync_wait != -1)
    m_query_critical(td->thrconn, query = g_strdup_printf("SET SESSION WSREP_SYNC_WAIT = %d", sync_wait), "Failed to set wsrep_sync_wait for the thread", NULL);
  g_free(query);
  set_transaction_isolation_level_repeatable_read(td->thrconn);
  guint    start_transaction_retry = 0;
  gboolean cont = FALSE;

  if (sync_thread_lock_mode == GTID)
  {
    while (!cont && (start_transaction_retry < MAX_START_TRANSACTION_RETRIES))
    {
      //    Uncommenting the sleep will cause inconsitent scenarios always, which is useful for debugging
      //      sleep(td->thread_id);
      g_debug("Thread %d: Start transaction #%d", td->thread_id, start_transaction_retry);
      m_query_critical(td->thrconn, "START TRANSACTION /*!40108 WITH CONSISTENT SNAPSHOT */", "Failed to start consistent snapshot", NULL);
      MYSQL_RES *res = m_store_result_critical(td->thrconn, "SHOW STATUS LIKE 'binlog_snapshot_gtid_executed'", "Failed to get binlog_snapshot_gtid_executed", NULL);
      if (res)
      {
        MYSQL_ROW row = mysql_fetch_row(res);
        if (row != NULL)
          td->binlog_snapshot_gtid_executed = remove_new_line(g_strdup(row[1]));
        else
          m_critical("Failed to get content of binlog_snapshot_gtid_executed");
        mysql_free_result(res);
        trace("Thread %d: GTID: %s", td->thread_id, td->binlog_snapshot_gtid_executed);
      }
      else
        m_critical("Failed to get content of binlog_snapshot_gtid_executed: %s", mysql_error(td->thrconn));
      start_transaction_retry++;
      g_async_queue_push(td->conf->gtid_pos_checked, GINT_TO_POINTER(1));
      cont = GPOINTER_TO_INT(g_async_queue_pop(td->conf->are_all_threads_in_same_pos)) == 1;
      if (!cont && start_transaction_retry < MAX_START_TRANSACTION_RETRIES)
      {
        dump_summary_note_retry();
      }
    }

    if (cont)
    {
      if (machine_log_json_enabled())
      {
        emit_dump_thread_event(G_LOG_LEVEL_MESSAGE,
            "all threads reached the same GTID position",
            "consistency_check", "consistent_snapshot", "finished",
            td->thread_id, NULL, NULL);
      }
      else
      {
        g_message("All threads in the same position. This will be a consistent backup.");
      }
      it_is_a_consistent_backup = TRUE;
    }
    else
    {
      m_critical("We were not able to sync all threads. We unsuccessfully tried %d times. Reducing the amount of threads might help.", MAX_START_TRANSACTION_RETRIES);
    }
  }
  else if (sync_thread_lock_mode == SNAP_CLONE)
  {
    m_query_critical(td->thrconn, start_transaction_with_snapshot_cloning, "Failed to clone the consistent snapshot of session %lu", snapshot_cloning_session_id);
    trace("Thread %d: Connection %lu cloned the consistent snapshot of session %lu", td->thread_id, mysql_thread_id(td->thrconn), snapshot_cloning_session_id);
  }
  else if (sync_thread_lock_mode != NO_LOCK)
    m_query_critical(td->thrconn, "START TRANSACTION /*!40108 WITH CONSISTENT SNAPSHOT */", "Failed to start consistent snapshot", NULL);
}

void initialize_snapshot_cloning_session_id(gulong session_id)
{
  snapshot_cloning_session_id = session_id;
  g_free(start_transaction_with_snapshot_cloning);
  start_transaction_with_snapshot_cloning = g_strdup_printf("START TRANSACTION WITH CONSISTENT SNAPSHOT FROM SESSION %lu", snapshot_cloning_session_id);
  trace("Connection %lu: donor of the consistent snapshot", snapshot_cloning_session_id);
}

static void check_connection_status(struct thread_data *td)
{
  if (get_product() == SERVER_TYPE_TIDB)
  {
    // Worker threads must set their tidb_snapshot in order to be safe
    // Because no locking has been used.
    set_tidb_snapshot(td->thrconn);
    if (machine_log_json_enabled())
    {
      emit_dump_thread_event(G_LOG_LEVEL_MESSAGE, "tidb snapshot set",
          "consistency_check", "tidb_snapshot", "finished",
          td->thread_id, NULL, NULL);
    }
    else
    {
      g_message("Thread %d: set to tidb_snapshot '%s'", td->thread_id,
          tidb_snapshot);
    }
  }

  /* Unfortunately version before 4.1.8 did not support consistent snapshot
   * transaction starts, so we cheat */
  if (need_dummy_read)
  {
    MYSQL_RES *res = m_store_result(td->thrconn, "SELECT /*!40001 SQL_NO_CACHE */ * FROM mysql.mydumperdummy", m_warning, "Failed to select on mysql.mydumperdummy", NULL);
    if (res)
      mysql_free_result(res);
  }
  if (need_dummy_toku_read)
  {
    MYSQL_RES *res = m_store_result(td->thrconn, "SELECT /*!40001 SQL_NO_CACHE */ * FROM mysql.tokudbdummy", m_warning, "Failed to select on mysql.tokudbdummy", NULL);
    if (res)
      mysql_free_result(res);
  }
}

/* Write some stuff we know about snapshot, before it changes */
static void write_source_info(FILE *file)
{
  //  get_binlog_position(conn, &initial_source_log, &initial_source_pos, &initial_source_gtid);

  if (initial_source_log || initial_source_gtid)
  {
    fprintf(file, "\n[source]\n# Channel_Name = '' # It can be use to setup replication FOR CHANNEL\n");
    if (initial_source_gtid && strlen(initial_source_gtid) > 0)
      fprintf(file, "# executed_gtid_set = \"%s\"\n", initial_source_gtid);
    if (initial_source_log && strlen(initial_source_log) > 0)
      fprintf(file, "# SOURCE_LOG_FILE = \"%s\"\n", initial_source_log);
    if (initial_source_pos && strlen(initial_source_pos) > 0)
      fprintf(file, "# SOURCE_LOG_POS = %s\n", initial_source_pos);

    if (source_data.enabled)
    {
      fprintf(file, "#SOURCE_HOST = \"%s\"\n#SOURCE_PORT = \n#SOURCE_USER = \"\"\n#SOURCE_PASSWORD = \"\"\n", hostname ? hostname : "");
      if (source_data.source_ssl)
        fprintf(file, "SOURCE_SSL = 1\n");
      else
        fprintf(file, "#SOURCE_SSL = {0|1}\n");
      if (initial_source_gtid && strlen(initial_source_gtid) > 0)
        fprintf(file, "executed_gtid_set = \"%s\"\n", initial_source_gtid);
      if (source_data.auto_position)
      {
        fprintf(file, "#SOURCE_LOG_FILE = \"%s\"\n#SOURCE_LOG_POS = %s\n", initial_source_log, initial_source_pos);
        fprintf(file, "SOURCE_AUTO_POSITION = 1\n");
      }
      else
      {
        fprintf(file, "SOURCE_LOG_FILE = \"%s\"\nSOURCE_LOG_POS = %s\n", initial_source_log, initial_source_pos);
        fprintf(file, "#SOURCE_AUTO_POSITION = {0|1}\n");
      }
      fprintf(file, "myloader_exec_reset_replica = %d\nmyloader_exec_change_source = %d\nmyloader_exec_start_replica = %d\n",
          source_data.exec_reset_replica ? 1 : 0, source_data.exec_change_source ? 1 : 0, source_data.exec_start_replica ? 1 : 0);
    }
    // Also in the log: with --stream the metadata file is removed by default
    const gchar *log_file = initial_source_log ? initial_source_log : "";
    const gchar *log_pos = initial_source_pos ? initial_source_pos : "";
    const gchar *gtid = initial_source_gtid ? initial_source_gtid : "";
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "source status written",
          "EVENT", "replication_status",
          "PHASE", "source_status",
          "STATUS", "finished",
          "THREAD_ID", "0",
          "BINLOG_FILE", log_file,
          "BINLOG_POS", log_pos,
          "GTID_SET", gtid,
          "FATAL", "false",
          NULL);
    }
    else
    {
      m_message_always("replication_status", "Written master status: binlog file: '%s' position: %s GTID set: '%s'", log_file, log_pos, gtid);
    }
  }

  fflush(file);
}

/* On a multi-threaded replica, Exec_Source_Log_Pos is the last checkpoint:
 * it can be behind the transactions already committed. */
static gboolean is_multi_threaded_replica(MYSQL *conn)
{
  const gchar *queries[] = {"SELECT @@replica_parallel_workers", "SELECT @@slave_parallel_workers", NULL};
  if (get_product() == SERVER_TYPE_MARIADB)
  {
    queries[0] = "SELECT @@slave_parallel_threads";
    queries[1] = NULL;
  }
  for (guint i = 0; queries[i]; i++)
  {
    if (mysql_query(conn, queries[i]))
      continue;
    MYSQL_RES *res = mysql_store_result(conn);
    MYSQL_ROW  row = res ? mysql_fetch_row(res) : NULL;
    gboolean   multi_threaded = row && row[0] && g_ascii_strtoull(row[0], NULL, 10) > 0;
    if (res)
      mysql_free_result(res);
    return multi_threaded;
  }
  return FALSE;
}

/* How far the replica status read without stopping the SQL thread can be
 * trusted: it depends on whether the global lock blocks the replica commits. */
static gchar *replica_status_consistency_label(MYSQL *conn)
{
  const gchar *lock = replica_status_lock ? replica_status_lock : "no global lock";
  switch (replica_status_consistency)
  {
    case REPLICA_STATUS_CONSISTENT:
      if (is_multi_threaded_replica(conn))
        return g_strdup_printf("consistent: GTID set only, %s blocks the replica commits but the file/position of a multi-threaded replica may be behind; use --replica-data for exact coordinates", lock);
      return g_strdup_printf("consistent: yes, %s blocks the replica commits", lock);
    case REPLICA_STATUS_DUMPED_TABLES_ONLY:
      return g_strdup_printf("consistent: dumped tables only, %s blocks the replica commits only on them; use --replica-data for exact coordinates", lock);
    default:
      return g_strdup_printf("consistent: no, %s does not block the replica commits; use --replica-data for exact coordinates", lock);
  }
}

/* With --replica-data the SQL thread was stopped before the lock, and the
 * [replication] sections are written to the metadata for myloader.
 * Without it (#2296), the replica's source coordinates are still logged and
 * written to the metadata, but as comments: the SQL thread was not stopped, so
 * they may not match the backup, and myloader must not use them (it would add
 * them to --set-gtid-purged). SHOW REPLICA STATUS is then optional: it must
 * not stop the dump, and it is skipped before MySQL 5.7, where it can block
 * behind a SQL thread waiting for our global read lock (MySQL bug #68460). */
static void write_replica_info(MYSQL *conn, FILE *file, gboolean write_metadata)
{
  MYSQL_RES   *slave = NULL;
  MYSQL_FIELD *fields;
  MYSQL_ROW    row;

  char *slavehost = NULL;
  char *slavelog = NULL;
  char *slavepos = NULL;
  char *slavegtid = NULL;

  char       *channel_name = NULL;
  const char *raw_channel_name = NULL;
  const char *gtid_title = NULL;
  guint       i;
  guint       slave_count = 0;
  if (!write_metadata && get_product() != SERVER_TYPE_MARIADB && (get_major() < 5 || (get_major() == 5 && get_secondary() < 7)))
  {
    g_debug("Replica status not logged: it needs --replica-data before MySQL 5.7");
    return;
  }
  // Only MariaDB's SHOW ALL SLAVES STATUS has Gtid_Slave_Pos
  gboolean     all_status = show_all_replicas_status && (isms || (!write_metadata && get_product() == SERVER_TYPE_MARIADB));
  const gchar *show_status = all_status ? show_all_replicas_status : show_replica_status;
  if (write_metadata)
    m_query_critical(conn, show_status, "Error executing %s", show_status);
  else if (mysql_query(conn, show_status))
  {
    g_debug("Replica status not logged: %s: %s", show_status, mysql_error(conn));
    return;
  }

  slave = mysql_store_result(conn);

  GString *replication_section_str = g_string_sized_new(100);
  gchar   *consistency = NULL;

  while (slave && (row = mysql_fetch_row(slave)))
  {
    g_string_set_size(replication_section_str, 0);
    fields = mysql_fetch_fields(slave);
    slavepos = NULL;
    slavelog = NULL;
    slavehost = NULL;
    slavegtid = NULL;
    channel_name = NULL;
    raw_channel_name = NULL;
    gtid_title = NULL;
    for (i = 0; i < mysql_num_fields(slave); i++)
    {
      if (!strcasecmp("exec_master_log_pos", fields[i].name) || !strcasecmp("exec_source_log_pos", fields[i].name))
      {
        slavepos = row[i];
      }
      else if (!strcasecmp("relay_master_log_file", fields[i].name) || !strcasecmp("relay_source_log_file", fields[i].name))
      {
        slavelog = row[i];
      }
      else if (!strcasecmp("master_host", fields[i].name) || !strcasecmp("source_host", fields[i].name))
      {
        slavehost = row[i];
      }
      else if (!strcasecmp("Executed_Gtid_Set", fields[i].name))
      {
        gtid_title = "Executed_Gtid_Set";
        slavegtid = remove_new_line(row[i]);
      }
      else if (!strcasecmp("Gtid_Slave_Pos", fields[i].name) || !strcasecmp("Gtid_source_Pos", fields[i].name))
      {
        gtid_title = g_strdup(fields[i].name);
        slavegtid = remove_new_line(row[i]);
      }
      else if (!strcasecmp("connection_name", fields[i].name) || !strcasecmp("Channel_Name", fields[i].name))
      {
        raw_channel_name = row[i];
        if (strlen(row[i]) > 1)
          channel_name = row[i];
      }
      g_string_append_printf(replication_section_str, "# %s = ", fields[i].name);
      (fields[i].type != MYSQL_TYPE_LONG && fields[i].type != MYSQL_TYPE_LONGLONG && fields[i].type != MYSQL_TYPE_INT24 && fields[i].type != MYSQL_TYPE_SHORT) ? g_string_append_printf(replication_section_str, "'%s'\n", remove_new_line(row[i])) : g_string_append_printf(replication_section_str, "%s\n", remove_new_line(row[i]));
    }
    if (slavehost && !write_metadata)
    {
      slave_count++;
      if (!consistency)
        consistency = replica_status_consistency_label(conn);
      fprintf(file,
          "\n# Replica SQL thread not stopped, %s.\n"
          "# myloader does not use this block: --replica-data writes a [replication] section.\n"
          "# [replication%s%s]\n",
          consistency, channel_name != NULL ? "." : "", channel_name != NULL ? channel_name : "");
      fprintf(file, "%s", replication_section_str->str);
      m_message_always("replication_status", "Replica status (SQL thread not stopped, %s): channel: '%s' source host: %s source binlog file: '%s' position: %s GTID set: '%s'",
          consistency, channel_name ? channel_name : "", slavehost, slavelog ? slavelog : "", slavepos ? slavepos : "", slavegtid ? slavegtid : "");
    }
    else if (slavehost)
    {
      slave_count++;
      fprintf(file, "\n[replication%s%s]\n", channel_name != NULL ? "." : "", channel_name != NULL ? channel_name : "");
      const gchar *sql_thread_note = replica_channel_sql_thread_note(raw_channel_name);
      if (sql_thread_note)
        fprintf(file, "# SQL thread before the dump: %s\n", sql_thread_note);

      if (slavegtid && strlen(slavegtid) > 0)
        fprintf(file, "%s = \"%s\"\n", gtid_title, slavegtid);

      if (replica_data.auto_position)
      {
        fprintf(file, "#SOURCE_LOG_FILE = \"%s\"\n#SOURCE_LOG_POS = %s\n", slavelog, slavepos);
        fprintf(file, "SOURCE_AUTO_POSITION = 1\n");
      }
      else
      {
        fprintf(file, "SOURCE_LOG_FILE = \"%s\"\nSOURCE_LOG_POS = %s\n", slavelog, slavepos);
        fprintf(file, "#SOURCE_AUTO_POSITION = {0|1}\n");
      }

      fprintf(file, "%s", replication_section_str->str);
      if (replica_data.source_ssl)
        fprintf(file, "SOURCE_SSL = 1\n");
      else
        fprintf(file, "#SOURCE_SSL = {0|1}\n");

      fprintf(file, "myloader_exec_reset_replica = %d\nmyloader_exec_change_source = %d\nmyloader_exec_start_replica = %d\n",
          replica_data.exec_reset_replica ? 1 : 0, replica_data.exec_change_source ? 1 : 0, replica_data.exec_start_replica ? 1 : 0);
      const gchar *channel = channel_name ? channel_name : "";
      const gchar *log_file = slavelog ? slavelog : "";
      const gchar *log_pos = slavepos ? slavepos : "";
      const gchar *gtid = slavegtid ? slavegtid : "";
      if (machine_log_json_enabled())
      {
        machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
            "MESSAGE", "replica status written",
            "EVENT", "replication_status",
            "PHASE", "replica_status",
            "STATUS", "finished",
            "THREAD_ID", "0",
            "CHANNEL", channel,
            "SOURCE_HOST", slavehost,
            "SOURCE_LOG_FILE", log_file,
            "SOURCE_LOG_POS", log_pos,
            "GTID_SET", gtid,
            "FATAL", "false",
            NULL);
      }
      else
      {
        m_message_always("replication_status", "Written slave status: channel: '%s' source host: %s source binlog file: '%s' position: %s GTID set: '%s'",
            channel, slavehost, log_file, log_pos, gtid);
      }
    }
  }
  g_string_free(replication_section_str, TRUE);
  g_free(consistency);
  if (write_metadata && slave_count > 1)
    emit_dump_thread_event(G_LOG_LEVEL_WARNING, "multisource replication detected",
        "replication_status", "replica_status", "warning",
        0, NULL, NULL);
  if (write_metadata && slave_count > 1)
    g_warning("Multisource replication found. Do not trust in the exec_master_log_pos as it might cause data inconsistencies. Search 'Replication and Transaction Inconsistencies' on MySQL Documentation");

  fflush(file);

  if (slave)
    mysql_free_result(slave);
}

static void thd_JOB_TABLE(struct thread_data *td, struct job *job);
gboolean    process_job_builder_job(struct thread_data *td, struct job *job)
{
  switch (job->type)
  {
    case JOB_DUMP_TABLE_LIST:
      thd_JOB_DUMP_TABLE_LIST(td, job);
      break;
    case JOB_DUMP_DATABASE:
      thd_JOB_DUMP_DATABASE(td, job);
      break;
    case JOB_DUMP_ALL_DATABASES:
      thd_JOB_DUMP_ALL_DATABASES(td, job);
      break;
    case JOB_TABLE:
      thd_JOB_TABLE(td, job);
      break;
    case JOB_WRITE_SOURCE_AND_REPLICA_STATUS:
      //      if (source_data.enabled)
      write_source_info(job->job_data);
      // Write replica information
      if (get_product() != SERVER_TYPE_TIDB)
        write_replica_info(td->thrconn, job->job_data, replica_data.enabled);
      g_async_queue_push(td->conf->source_and_replica_status_queue, GINT_TO_POINTER(1));
      g_free(job);
      break;
    case JOB_SHUTDOWN:
      g_free(job);
      return FALSE;
      break;
    default:
      m_error("Something very bad happened!");
  }
  return TRUE;
}

gboolean process_job(struct thread_data *td, struct job *job)
{
  switch (job->type)
  {
    case JOB_DETERMINE_CHUNK_TYPE:
      set_chunk_strategy_for_dbt(td->thrconn, (struct db_table *)(job->job_data));
      g_free(job);
      break;
    case JOB_DUMP:
      thd_JOB_DUMP(td, job);
      break;
    case JOB_DUMP_NON_INNODB:
      thd_JOB_DUMP(td, job);
      break;
    case JOB_DEFER:
    {
      /* Balances the increment in get_next_dbt_and_chunk_step_item; without this the chunk builder hangs forever. */
      struct db_table *dbt = (struct db_table *)job->job_data;
      g_mutex_lock(dbt->chunks_mutex);
      dbt->current_threads_running--;
      g_mutex_unlock(dbt->chunks_mutex);
      g_free(job);
      break;
    }
    case JOB_CHECKSUM:
      do_JOB_CHECKSUM(td, job);
      break;
    case JOB_CREATE_DATABASE:
      do_JOB_CREATE_DATABASE(td, job);
      break;
    case JOB_CREATE_TABLESPACE:
      do_JOB_CREATE_TABLESPACE(td, job);
      break;
    case JOB_SCHEMA:
      do_JOB_SCHEMA(td, job);
      break;
    case JOB_VIEW:
      do_JOB_VIEW(td, job);
      break;
    case JOB_SEQUENCE:
      do_JOB_SEQUENCE(td, job);
      break;
    case JOB_TRIGGERS:
      do_JOB_TRIGGERS(td, job);
      break;
    case JOB_SCHEMA_TRIGGERS:
      do_JOB_SCHEMA_TRIGGERS(td, job);
      break;
    case JOB_SCHEMA_ROUTINES:
      do_JOB_SCHEMA_ROUTINES(td, job);
      break;
    case JOB_SCHEMA_EVENTS:
      do_JOB_SCHEMA_EVENTS(td, job);
      break;
      /*    case JOB_WRITE_MASTER_STATUS:
            write_snapshot_info(td->thrconn, job->job_data);
            g_async_queue_push(td->conf->source_and_replica_status_queue,GINT_TO_POINTER(1));
            g_free(job);
            break;
            */
    case JOB_SHUTDOWN:
      g_free(job);
      return FALSE;
      break;
    default:
      m_error("Something very bad happened! %d", job->type);
  }
  return TRUE;
}

void check_pause_resume(struct thread_data *td)
{
  if (td->conf->pause_resume)
  {
    td->pause_resume_mutex = (GMutex *)g_async_queue_try_pop(td->conf->pause_resume);
    if (td->pause_resume_mutex != NULL)
    {
      if (machine_log_json_enabled())
      {
        emit_dump_thread_event(G_LOG_LEVEL_MESSAGE, "dump thread paused",
            "dump_thread", "pause_resume", "paused",
            td->thread_id, NULL, NULL);
      }
      else
      {
        g_message("Thread %d: Pausing thread", td->thread_id);
      }
      g_mutex_lock(td->pause_resume_mutex);
      g_mutex_unlock(td->pause_resume_mutex);
      td->pause_resume_mutex = NULL;
    }
  }
}

/* A worker transaction keeps the metadata lock of every table it opened until
   it ends. A DDL statement on a table waits for the idle workers that hold it,
   and the workers that open the table afterwards wait for the DDL, so the dump
   never ends (issue #2420). Every job of a worker that holds a consistent
   snapshot is followed by ROLLBACK TO SAVEPOINT, which releases the locks taken
   by the job and keeps the snapshot. A DDL statement then makes the next read
   of the table fail, as the snapshot can not read the new definition, unless
   the DDL lock makes it wait for the dump.

   A transaction with a SAVEPOINT is written to the binary log when it commits.
   The workers never commit: their connection is closed at the end, which rolls
   the transaction back, so the savepoint needs no SET SQL_LOG_BIN = 0. */
static void set_savepoint(struct thread_data *td)
{
  static gint warned = FALSE;
  // NO_LOCK workers do not start a transaction
  if (sync_thread_lock_mode == NO_LOCK)
    return;
  if (m_query(td->thrconn, "SAVEPOINT mydumper", m_message, "Thread %d: Failed to set the savepoint", td->thread_id))
  {
    if (g_atomic_int_compare_and_exchange(&warned, FALSE, TRUE))
      g_warning(
          "Savepoints are not available (%s): the threads keep the metadata locks of the tables they dump until "
          "they end, and a DDL statement on a table during the dump can block the dump, the DDL and every query on the table",
          mysql_error(td->thrconn));
    return;
  }
  td->savepoint = TRUE;
}

static void release_metadata_locks(struct thread_data *td)
{
  if (td->savepoint)
    m_query_critical(td->thrconn, "ROLLBACK TO SAVEPOINT mydumper", "Thread %d: Failed to release the metadata locks", td->thread_id);
}

static void process_queue(GAsyncQueue *queue, struct thread_data *td, gboolean do_builder, GAsyncQueue *chunk_step_queue)
{
  struct job *job = NULL;
  for (;;)
  {
    check_pause_resume(td);
    if (chunk_step_queue)
    {
      g_async_queue_push(chunk_step_queue, GINT_TO_POINTER(1));
    }
    job = (struct job *)g_async_queue_pop(queue);
    if (shutdown_triggered && (job->type != JOB_SHUTDOWN))
    {
      if (machine_log_json_enabled())
      {
        emit_dump_thread_event(G_LOG_LEVEL_MESSAGE, "dump thread cancelled",
            "dump_thread", "shutdown", "cancelled",
            td->thread_id, NULL, NULL);
      }
      else
      {
        g_message("Thread %d: Process has been cancelled", td->thread_id);
      }
      return;
    }
    gboolean more = do_builder ? process_job_builder_job(td, job) : process_job(td, job);
    release_metadata_locks(td);
    if (!more)
      break;
  }
}

void build_lock_tables_statement(struct configuration *conf)
{
  g_mutex_lock(non_transactional_table->mutex);
  GList           *iter = non_transactional_table->list;
  struct db_table *dbt;
  if (iter != NULL)
  {
    dbt = (struct db_table *)iter->data;
    conf->lock_tables_statement = g_string_sized_new(30);
    g_string_printf(conf->lock_tables_statement, "LOCK TABLES %s%s%s.%s%s%s READ LOCAL",
        identifier_quote_character_str, dbt->database->source_database, identifier_quote_character_str, identifier_quote_character_str, dbt->table, identifier_quote_character_str);
    iter = iter->next;
    for (; iter != NULL; iter = iter->next)
    {
      dbt = (struct db_table *)iter->data;
      g_string_append_printf(conf->lock_tables_statement, ", %s%s%s.%s%s%s READ LOCAL",
          identifier_quote_character_str, dbt->database->source_database, identifier_quote_character_str, identifier_quote_character_str, dbt->table, identifier_quote_character_str);
    }
  }
  g_mutex_unlock(non_transactional_table->mutex);
}

void update_estimated_remaining_chunks_on_dbt(struct db_table *dbt)
{
  GList  *l = dbt->chunks;
  guint64 total = 0;
  while (l != NULL)
  {
    switch (((struct chunk_step_item *)l)->chunk_type)
    {
      case INTEGER:
        total += ((union chunk_step *)(l->data))->integer_step.estimated_remaining_steps;
        break;
      default:
        total++;
        break;
    }
    l = l->next;
  }
  dbt->estimated_remaining_steps = total;
}

static void connect_thread(struct thread_data *td)
{
  // mysql_init is not thread safe, especially in Connector/C
  g_mutex_lock(init_mutex);
  td->thrconn = mysql_init(NULL);
  g_mutex_unlock(init_mutex);

  initialize_thread(td);
  execute_gstring(td->thrconn, set_session);

  // Initialize connection
  if (!skip_tz)
    m_query_critical(td->thrconn, "/*!40103 SET TIME_ZONE='+00:00' */", "Failed to set time zone", NULL);
}

// Locks and dumps the non-transactional tables. It must run on its own
// connection: LOCK TABLES implicitly commits the transaction of the session,
// so a worker that runs it loses its consistent snapshot.
static void *non_transactional_thread(struct thread_data *td)
{
  connect_thread(td);

  if (machine_log_json)
  {
    gchar *thread_id = g_strdup_printf("%u", td->thread_id);
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "locking non-transactional tables",
        "EVENT", "dump_phase",
        "PHASE", "lock_non_transactional",
        "STATUS", "started",
        "THREAD_ID", thread_id,
        NULL);
    g_free(thread_id);
  }
  else
  {
    g_message("Thread %d: Locking non-transactional tables", td->thread_id);
  }
  trace("Thread %d: sending: %s", td->thread_id, td->conf->lock_tables_statement->str);
  m_query_critical(td->thrconn, td->conf->lock_tables_statement->str, "Error locking non-transactional tables", NULL);

  // This push will unlock the FTWRL on the Main Connection
  g_async_queue_push(td->conf->unlock_tables, GINT_TO_POINTER(1));

  process_queue(td->conf->non_transactional.queue, td, FALSE, td->conf->non_transactional.request_chunk);
  process_queue(td->conf->non_transactional.defer, td, FALSE, NULL);

  m_query_critical(td->thrconn, UNLOCK_TABLES, "Error unlocking non-transactional tables", NULL);

  g_message("Thread %d: Non-transactional tables are done, shutting down", td->thread_id);
  mysql_close(td->thrconn);
  mysql_thread_end();
  return NULL;
}

// Called by the main thread while the global lock is held, once the list of
// non-transactional tables is known and before letting the workers start
// dumping data. Without non-transactional tables, the workers drain the
// (empty) non-transactional queues themselves. Returns TRUE when started.
gboolean start_non_transactional_threads(struct configuration *conf)
{
  guint n;
  if (conf->lock_tables_statement == NULL)
    return FALSE;
  g_message("Creating %u threads for non-transactional tables", num_non_transactional_threads);
  // The chunk builder has not finished the non-transactional queues yet: it
  // waits for the first chunk request, which comes from these threads
  conf->non_transactional.num_threads = num_non_transactional_threads;
  non_transactional_threads = g_new(GThread *, num_non_transactional_threads);
  non_transactional_thread_data = g_new(struct thread_data, num_non_transactional_threads);
  for (n = 0; n < num_non_transactional_threads; n++)
  {
    initialize_thread_data(&non_transactional_thread_data[n], conf, num_threads + n + 1, TRUE);
    non_transactional_threads[n] =
        m_thread_new("non_trx", (GThreadFunc)non_transactional_thread, &non_transactional_thread_data[n], "Non-transactional thread could not be created");
  }
  non_transactional_threads_started = TRUE;
  return TRUE;
}

static void *working_thread(struct thread_data *td)
{
  connect_thread(td);

  initialize_consistent_snapshot(td);
  check_connection_status(td);
  set_savepoint(td);

  g_async_queue_push(td->conf->ready, GINT_TO_POINTER(1));
  // Thread Ready to process jobs

  if (machine_log_json)
  {
    gchar *thread_id = g_strdup_printf("%u", td->thread_id);
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "creating dump jobs",
        "EVENT", "dump_phase",
        "PHASE", "create_jobs",
        "STATUS", "started",
        "THREAD_ID", thread_id,
        NULL);
    g_free(thread_id);
  }
  else
  {
    g_message("Thread %d: Creating Jobs", td->thread_id);
  }
  process_queue(td->conf->initial_queue, td, TRUE, NULL);
  g_async_queue_push(td->conf->initial_completed_queue, GINT_TO_POINTER(1));

  if (machine_log_json)
  {
    gchar *thread_id = g_strdup_printf("%u", td->thread_id);
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "processing schema jobs",
        "EVENT", "dump_phase",
        "PHASE", "process_schema",
        "STATUS", "started",
        "THREAD_ID", thread_id,
        NULL);
    g_free(thread_id);
  }
  else
  {
    g_message("Thread %d: Processing Schema jobs", td->thread_id);
  }
  process_queue(td->conf->schema_queue, td, FALSE, NULL);

  if (stream)
    send_initial_metadata();

  if (!no_data)
  {
    if (machine_log_json)
    {
      gchar *thread_id = g_strdup_printf("%u", td->thread_id);
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "starting non-transactional data export",
          "EVENT", "dump_phase",
          "PHASE", "export_non_transactional",
          "STATUS", "started",
          "THREAD_ID", thread_id,
          NULL);
      g_free(thread_id);
    }
    else
    {
      g_message("Thread %d: Schema jobs are done, Starting exporting data for Non-Transactional tables", td->thread_id);
    }

    g_async_queue_push(td->conf->ready, GINT_TO_POINTER(1));
    g_async_queue_pop(td->conf->ready_non_transactional_queue);

    if (non_transactional_threads_started)
    {
      // The non-transactional threads lock and dump them, so this thread keeps its snapshot
      trace("Thread %d: Non-transactional tables are dumped by the non-transactional threads", td->thread_id);
    }
    else
    {
      // There are no non-transactional tables to lock: with --trx-tables they
      // are dumped as transactional and without it the queues will be empty
      process_queue(td->conf->non_transactional.queue, td, FALSE, td->conf->non_transactional.request_chunk);
      process_queue(td->conf->non_transactional.defer, td, FALSE, NULL);

      // This push will unlock the FTWRL on the Main Connection
      g_async_queue_push(td->conf->unlock_tables, GINT_TO_POINTER(1));
    }

    // Processing Transactional tables
    if (machine_log_json)
    {
      gchar *thread_id = g_strdup_printf("%u", td->thread_id);
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "starting transactional data export",
          "EVENT", "dump_phase",
          "PHASE", "export_transactional",
          "STATUS", "started",
          "THREAD_ID", thread_id,
          NULL);
      g_free(thread_id);
    }
    else
    {
      g_message("Thread %d: Non-Transactional tables are done, Starting exporting data for Transactional tables", td->thread_id);
    }
    process_queue(td->conf->transactional.queue, td, FALSE, td->conf->transactional.request_chunk);
    process_queue(td->conf->transactional.defer, td, FALSE, NULL);
  }
  else
  {
    g_async_queue_push(td->conf->unlock_tables, GINT_TO_POINTER(1));
  }

  if (machine_log_json)
  {
    gchar *thread_id = g_strdup_printf("%u", td->thread_id);
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "processing remaining object jobs",
        "EVENT", "dump_phase",
        "PHASE", "post_data_objects",
        "STATUS", "started",
        "THREAD_ID", thread_id,
        NULL);
    g_free(thread_id);
  }
  else
  {
    g_message("Thread %d: Processing remaining objects jobs", td->thread_id);
  }
  process_queue(td->conf->post_data_queue, td, FALSE, NULL);

  if (machine_log_json)
  {
    gchar *thread_id = g_strdup_printf("%u", td->thread_id);
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "dump thread shutting down",
        "EVENT", "dump_phase",
        "PHASE", "shutdown",
        "STATUS", "finished",
        "THREAD_ID", thread_id,
        NULL);
    g_free(thread_id);
  }
  else
  {
    g_message("Thread %d: Shutting down", td->thread_id);
  }

  if (td->binlog_snapshot_gtid_executed != NULL)
    g_free(td->binlog_snapshot_gtid_executed);

  if (td->thrconn)
    mysql_close(td->thrconn);
  mysql_thread_end();
  return NULL;
}

// The engine comes from SHOW TABLE STATUS, which reports it whatever the
// sql_mode is; SHOW CREATE TABLE omits it in ANSI mode (#2301).
static gboolean is_transactional_engine(const gchar *engine)
{
  return engine != NULL && (!g_ascii_strcasecmp("InnoDB", engine) || !g_ascii_strcasecmp("TokuDB", engine) || !g_ascii_strcasecmp("ROCKSDB", engine));
}

static void new_table_to_dump(MYSQL *conn, struct configuration *conf, gboolean is_view, gboolean is_sequence, struct database *database, char *table, char *collation, gchar *ecol)
{
  struct db_table *dbt = NULL;
  gboolean         b = new_db_table(&dbt, conn, conf, database, table, collation, is_sequence, is_view);
  if (b)
  {
    // Set before any job of this table is created: the schema job checks it.
    dbt->is_transactional = !is_view && !is_sequence && is_transactional_engine(ecol);
    // if a view or sequence we care only about schema
    if (is_sequence)
    {
      if (!no_schemas && !dbt->object_to_export.no_schema)
      {
        create_job_to_dump_sequence(dbt);
      }
    }
    else if (is_view)
    {
      if (!no_schemas && !dbt->object_to_export.no_schema)
      {
        create_job_to_dump_view(dbt);
      }
      if (views_as_tables)
      {
        g_mutex_lock(non_transactional_table->mutex);
        non_transactional_table->list = g_list_prepend(non_transactional_table->list, dbt);
        non_transactional_table->count++;
        g_mutex_unlock(non_transactional_table->mutex);
      }
    }
    else
    {
      // with --trx-tables we dump all as transactional tables
      if (!no_schemas && !dbt->object_to_export.no_schema)
      {
        g_mutex_lock(table_schemas_mutex);
        table_schemas = g_list_prepend(table_schemas, dbt);
        g_mutex_unlock(table_schemas_mutex);
        create_job_to_dump_table_schema(dbt);
      }
      if (dump_triggers && !database->dump_triggers && !dbt->object_to_export.no_trigger)
      {
        create_job_to_dump_triggers(conn, dbt);
      }
      if (!no_data && !dbt->object_to_export.no_data)
      {
        if (ecol != NULL && g_ascii_strcasecmp("MRG_MYISAM", ecol))
        {
          if (!dbt->checksum.skip_data && !(get_major() == 5 && get_secondary() == 7 && dbt->has_json_fields))
          {
            create_job_to_dump_checksum(dbt);
          }
          if (trx_tables || dbt->is_transactional)
          {
            g_mutex_lock(transactional_table->mutex);
            transactional_table->list = g_list_prepend(transactional_table->list, dbt);
            transactional_table->count++;
            g_mutex_unlock(transactional_table->mutex);
          }
          else
          {
            g_mutex_lock(non_transactional_table->mutex);
            non_transactional_table->list = g_list_prepend(non_transactional_table->list, dbt);
            non_transactional_table->count++;
            g_mutex_unlock(non_transactional_table->mutex);
          }
        }
        else
        {
          g_warning("Data from `%s`.`%s` will not be exported", database->source_database, dbt->table);
        }
      }
    }
  }
}

// Stored Procedures, Functions and Events are not attached to tables, so we
// need to define when we need to dump them or not. Having regex filters makes
// this hard because we don't know if a full schema is filtered or not, and we
// can't decide it based on the tables from a schema being dumped. So we only
// use the skip list and regex to decide, and one match is enough to dump all.

static gboolean determine_if_schema_is_elected_to_dump_routines(MYSQL *conn, struct database *database)
{
  char      *query;
  MYSQL_RES *result;
  MYSQL_ROW  row;

  g_assert(nroutines > 0);
  for (guint r = 0; r < nroutines; r++)
  {
    query = g_strdup_printf("SHOW %s STATUS WHERE CAST(Db AS BINARY) = '%s'", routine_type[r], database->source_database_escaped);
    result = m_store_result(conn, query, m_critical, "Error showing procedure on: %s - Could not execute query", database->source_database);
    g_free(query);
    if (!result)
      return FALSE;
    while ((row = mysql_fetch_row(result)))
    {
      /* Checks skip list on 'database.sp' string */
      if (check_skiplist(database->source_database, row[1]))
        continue;

      /* Checks PCRE expressions on 'database.sp' string */
      if (!eval_regex(database->source_database, row[1]))
        continue;

      mysql_free_result(result);
      return TRUE;
    }
    mysql_free_result(result);
  }  // for (i= 0; i < upper_bound; i++)
  return FALSE;
}

static gboolean determine_if_schema_is_elected_to_dump_events(MYSQL *conn, struct database *database)
{
  char      *query;
  MYSQL_RES *result;
  MYSQL_ROW  row;

  query = g_strdup_printf("SHOW EVENTS FROM %s%s%s", identifier_quote_character_str, database->source_database, identifier_quote_character_str);
  result = m_store_result(conn, query, m_critical, "Error showing events on: %s - Could not execute query", database->source_database);
  g_free(query);
  if (!result)
    return FALSE;
  while ((row = mysql_fetch_row(result)))
  {
    /* Checks skip list on 'database.event' string */
    if (check_skiplist(database->source_database, row[1]))
      continue;
    /* Checks PCRE expressions on 'database.event' string */
    if (!eval_regex(database->source_database, row[1]))
      continue;

    mysql_free_result(result);
    return TRUE;
  }
  mysql_free_result(result);
  return FALSE;
}

static void dump_database_thread(MYSQL *conn, struct database *database)
{
  if (mysql_select_db(conn, database->source_database))
  {
    emit_dump_thread_event(G_LOG_LEVEL_CRITICAL, "could not select database",
        "dump_database", "create_database_jobs", "failed",
        0, database->source_database, NULL);
    g_critical("Could not select database: %s (%s)", database->source_database, mysql_error(conn));
    errors++;
    return;
  }

  gchar     *query = build_show_table_status_query(NULL, NULL);
  MYSQL_RES *result = m_store_result(conn, query, m_critical, "Error showing tables on: %s - Could not execute query", database->source_database);
  g_free(query);
  if (!result)
    return;

  guint ecol = -1, ccol = -1, collcol = -1, rowscol = 0;
  determine_show_table_status_columns(result, &ecol, &ccol, &collcol, &rowscol);

  MYSQL_ROW row;
  while ((row = mysql_fetch_row(result)))
  {
    int dump = 1;
    int is_view = 0;
    int is_sequence = 0;

    /* We now do care about views!
            num_fields>1 kicks in only in case of 5.0 SHOW FULL TABLES or SHOW
       TABLE STATUS row[1] == NULL if it is a view in 5.0 'SHOW TABLE STATUS'
            row[1] == "VIEW" if it is a view in 5.0 'SHOW FULL TABLES'
    */
    if ((is_mysql_like() ||
            get_product() == SERVER_TYPE_TIDB || use_information_schema) &&
        (row[ecol] == NULL) &&
        (row[ccol] == NULL || !strcmp(row[ccol], "VIEW")))
      is_view = 1;

    if ((get_product() == SERVER_TYPE_MARIADB) &&
        !strcmp(row[ccol], "SEQUENCE"))
      is_sequence = 1;

    /* Check for broken tables, i.e. mrg with missing source tbl */
    if (!is_view && row[ecol] == NULL)
    {
      emit_dump_thread_event(G_LOG_LEVEL_WARNING, "broken table detected",
          "dump_table", "table_discovery", "warning",
          0, database->source_database, row[0]);
      g_warning("Broken table detected, please review: %s.%s", database->source_database,
          row[0]);
      if (exit_if_broken_table_found)
        m_error("Broken table detected");
      dump = 0;
    }

    /* Skip ignored engines, handy for avoiding Merge, Federated or Blackhole
     * :-) dumps */
    if (dump && ignore_engines && !is_view && !is_sequence)
    {
      if (m_pstrstr(ignore_engines, row[ecol]))
      {
        dump = 0;
        break;
      }
    }

    /* Skip views */
    if (is_view && no_dump_views)
      dump = 0;

    if (is_sequence && no_dump_sequences)
      dump = 0;

    if (!dump)
    {
      dump_summary_note_skipped();
      continue;
    }

    /* In case of table-list option is enabled, check if table is part of the
     * list */
    /* if tables and db both exists , should not call dump_database_thread */
    if (tables && !is_table_in_list(database->source_database, row[0], tables))
    {
      dump_summary_note_skipped();
      continue;
    }

    /* Special tables */
    if (is_mysql_special_tables(database->source_database, row[0]))
    {
      dump_summary_note_skipped();
      continue;
    }

    /* Checks skip list on 'database.table' string */
    if (check_skiplist(database->source_database, row[0]))
    {
      dump_summary_note_skipped();
      continue;
    }

    /* Checks PCRE expressions on 'database.table' string */
    if (!eval_regex(database->source_database, row[0]))
    {
      dump_summary_note_skipped();
      continue;
    }

    warn_if_schema_create_excluded(database);

    /* Check if the table was recently updated */
    if (no_updated_tables && !is_view && !is_sequence)
    {
      GList *iter;
      for (iter = no_updated_tables; iter != NULL; iter = iter->next)
      {
        if (g_ascii_strcasecmp(
                iter->data, g_strdup_printf("%s.%s", database->source_database, row[0])) == 0)
        {
          if (machine_log_json_enabled())
          {
            emit_dump_thread_event(G_LOG_LEVEL_MESSAGE, "table skipped because it was not updated",
                "dump_table", "table_discovery", "cancelled",
                0, database->source_database, row[0]);
          }
          else
          {
            g_message("NO UPDATED TABLE: %s.%s", database->source_database, row[0]);
          }
          dump = 0;
        }
      }
    }

    if (!dump)
    {
      dump_summary_note_skipped();
      continue;
    }
    create_job_to_dump_table(is_view, is_sequence, database, g_strdup(row[tablecol]), g_strdup(row[collcol]), g_strdup(row[ecol]));
  }

  mysql_free_result(result);

  if (dump_routines && determine_if_schema_is_elected_to_dump_routines(conn, database))
    create_job_to_dump_routines(database);

  if (dump_events && determine_if_schema_is_elected_to_dump_events(conn, database))
    create_job_to_dump_events(database);

  if (dump_triggers && database->dump_triggers)
    create_job_to_dump_schema_triggers(database);

  return;
}

static void thd_JOB_TABLE(struct thread_data *td, struct job *job)
{
  struct dump_table_job *dtj = (struct dump_table_job *)job->job_data;
  new_table_to_dump(td->thrconn, td->conf, dtj->is_view, dtj->is_sequence, dtj->database, dtj->table,
      dtj->collation, dtj->engine);
  free(dtj->collation);
  free(dtj->engine);
  free(dtj);
}
