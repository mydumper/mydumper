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

#include <errmsg.h>
#include <errno.h>
#include <fcntl.h>
#include <glib.h>
#include <glib/gstdio.h>
#include <mysql.h>
#include <mysqld_error.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/wait.h>

#include "myloader/myloader_restore.h"

#include "myloader/myloader.h"
#include "myloader/myloader_common.h"
#include "myloader/myloader_database.h"
#include "myloader/myloader_global.h"
#include "myloader/myloader_process.h"
#include "myloader/myloader_process_filename.h"
#include "logging.h"

extern guint    statement_buffer_shrink_threshold_mb;
guint           statement_buffer_shrink_threshold = 0;
extern gboolean dry_run;

struct statement *new_statement();
guint             max_transaction_size = DEFAULT_MAX_TRANSACTION_SIZE;
gboolean          skip_definer = FALSE;
gboolean          insert_ignore = FALSE;
gchar            *replace_definer = NULL;
GAsyncQueue      *connection_pool = NULL;
static gboolean   release_idle_connections = FALSE;  // Protected by the connection_pool lock.
GAsyncQueue      *restore_queues = NULL;
GAsyncQueue      *free_results_queue = NULL;
int (*restore_data_from_file)(struct thread_data *, const char *, gboolean, struct database *, enum restore_job_statement_type restore_job_statement_type) = NULL;
gchar      *replace_definer_str = NULL;
GMutex     *load_data_list_mutex = NULL;
GHashTable *load_data_list = NULL;
/* TRUE once every file has been received: a .dat file not received by then never will be */
static gboolean load_data_list_closed = FALSE;

/* Structure for synchronizing LOAD DATA file processing.
 * When .sql file (with LOAD DATA statement) arrives before .dat file,
 * the processor must wait until .dat file is ready. */
struct load_data_sync
{
  GMutex  *mutex;
  GCond   *cond;
  gboolean ready;   /* TRUE when the wait is over */
  gboolean missing; /* TRUE when the wait ended because all files were received without this .dat file */
};

static void emit_restore_file_event(GLogLevelFlags level, const gchar *message, const gchar *event, const gchar *phase, const gchar *status, struct thread_data *td, struct connection_data *cd, const gchar *filename, guint line_from, guint line_to, gint error_code)
{
  gchar *thread_id = NULL;
  gchar *connection_id = NULL;
  gchar *line_from_text = NULL;
  gchar *line_to_text = NULL;
  gchar *error_text = NULL;

  if (!machine_log_json_enabled())
  {
    return;
  }

  thread_id = td != NULL ? g_strdup_printf("%u", td->thread_id) : NULL;
  connection_id = cd != NULL ? g_strdup_printf("%ld", cd->connection_id) : NULL;
  line_from_text = line_from > 0 ? g_strdup_printf("%u", line_from) : NULL;
  line_to_text = line_to > 0 ? g_strdup_printf("%u", line_to) : NULL;
  error_text = error_code > 0 ? g_strdup_printf("%d", error_code) : NULL;

  machine_log_event(G_LOG_DOMAIN, level,
      "MESSAGE", message,
      "EVENT", event,
      "PHASE", phase,
      "STATUS", status,
      "THREAD_ID", thread_id != NULL ? thread_id : "",
      "CONNECTION_ID", connection_id != NULL ? connection_id : "",
      "FILENAME", filename != NULL ? filename : "",
      "LINE_FROM", line_from_text != NULL ? line_from_text : "",
      "LINE_TO", line_to_text != NULL ? line_to_text : "",
      "ERROR_CODE", error_text != NULL ? error_text : "",
      "RETRYABLE", "false",
      "FATAL", (level & (G_LOG_LEVEL_ERROR | G_LOG_LEVEL_CRITICAL)) != 0U ? "true" : "false",
      NULL);

  g_free(thread_id);
  g_free(connection_id);
  g_free(line_from_text);
  g_free(line_to_text);
  g_free(error_text);
}

void                    *restore_thread(MYSQL *thrconn);
struct statement         release_connection_statement = {0, 0, NULL, NULL, CLOSE, FALSE, NULL, 0, NULL, NULL};
struct io_restore_result end_restore_thread = {NULL, NULL};

GThread **restore_threads = NULL;

extern gchar *ignore_errors;
/*
// Issue #2075: Structure for background FIFO unlink thread
struct fifo_unlink_data {
  gchar *fifo_filename;
  int child_pid;
};

// Issue #2075: Background thread that unlinks FIFO after confirming data is flowing
// This ensures automatic cleanup on crash without affecting LOAD DATA operation
static void *load_data_fifo_unlink_thread(void *data) {
  struct fifo_unlink_data *fud = (struct fifo_unlink_data *)data;

  // Wait a bit for MySQL to process the LOAD DATA statement and open the FIFO
  // The decompressor subprocess blocks on write-open until MySQL opens for read
  g_usleep(100000);  // 100ms - should be enough for MySQL to start processing

  // Check if subprocess is still alive (means MySQL connected and data is flowing)
  int status = 0;
  pid_t result = waitpid(fud->child_pid, &status, WNOHANG);

  if (result == 0) {
    // Subprocess still running = MySQL must have connected (otherwise child would be blocked)
    // Safe to unlink - the pipe stays usable through open file descriptors
    if (remove(fud->fifo_filename) == 0) {
      g_debug("Issue #2075: Unlinked LOAD DATA FIFO %s after MySQL connected", fud->fifo_filename);
    }
  } else {
    // Subprocess already finished - MySQL read all data, FIFO will be cleaned up normally
    g_debug("Issue #2075: Subprocess for %s already finished", fud->fifo_filename);
  }

  g_free(fud->fifo_filename);
  g_free(fud);
  return NULL;
}


// Issue #2075: Start background thread to unlink LOAD DATA FIFO
static void schedule_load_data_fifo_unlink(const gchar *fifo_filename, int child_pid) {
  struct fifo_unlink_data *fud = g_new0(struct fifo_unlink_data, 1);
  fud->fifo_filename = g_strdup(fifo_filename);
  fud->child_pid = child_pid;

  // Spawn detached thread - it will clean itself up
  g_thread_new("fifo_unlink", load_data_fifo_unlink_thread, fud);
}
*/

void initialize_restore()
{
  statement_buffer_shrink_threshold = statement_buffer_shrink_threshold_mb * 1024 * 1024;
  load_data_list_mutex = g_mutex_new();
  load_data_list = g_hash_table_new(g_str_hash, g_str_equal);
  if (replace_definer)
    replace_definer_str = g_strdup_printf("DEFINER=%s", replace_definer);
}

static void close_idle_connection(struct connection_data *cd)
{
  if (cd->thrconn != NULL)
  {
    trace("Closing idle connection: %ld", cd->connection_id);
    mysql_close(cd->thrconn);
    cd->thrconn = NULL;
    cd->connection_id = 0;
    cd->current_database = NULL;
  }
}

static void return_connection_to_pool(struct connection_data *cd)
{
  g_async_queue_lock(connection_pool);
  cd->idle_since = g_get_monotonic_time();
  if (release_idle_connections)
    close_idle_connection(cd);
  g_async_queue_push_unlocked(connection_pool, cd);
  g_async_queue_unlock(connection_pool);
}

void set_connection_pool_idle_release(gboolean release)
{
  g_async_queue_lock(connection_pool);
  release_idle_connections = release;
  if (release)
  {
    gint available = g_async_queue_length_unlocked(connection_pool);
    for (gint i = 0; i < available; i++)
    {
      struct connection_data *cd = g_async_queue_try_pop_unlocked(connection_pool);
      close_idle_connection(cd);
      g_async_queue_push_unlocked(connection_pool, cd);
    }
  }
  g_async_queue_unlock(connection_pool);
}

/* Issue #2356: connections are shared by the schema, loader and index workers,
 * and one stage often waits for another, leaving connections in the pool with
 * nothing to do. Log every change in the number of connections that have been
 * idle for longer than --idle-connection-log-threshold seconds, so the user can
 * see it and tune the thread options. */
guint           idle_connection_log_threshold = 30;
static guint    idle_connections_reported = 0;
static GMutex   idle_monitor_mutex;
static GCond    idle_monitor_cond;
static gboolean idle_monitor_stop = FALSE;
static GThread *idle_monitor_thread = NULL;

guint count_idle_connections(gint64 now, gint64 threshold_us)
{
  guint idle = 0;
  g_async_queue_lock(connection_pool);
  gint available = g_async_queue_length_unlocked(connection_pool);
  for (gint i = 0; i < available; i++)
  {
    struct connection_data *cd = g_async_queue_try_pop_unlocked(connection_pool);
    // A connection closed by set_connection_pool_idle_release() is not open on the server anymore.
    if (cd->thrconn != NULL && now - cd->idle_since >= threshold_us)
      idle++;
    g_async_queue_push_unlocked(connection_pool, cd);
  }
  g_async_queue_unlock(connection_pool);
  return idle;
}

gboolean check_idle_connections(gint64 now)
{
  guint idle = count_idle_connections(now, (gint64)idle_connection_log_threshold * G_USEC_PER_SEC);
  if (idle == idle_connections_reported)
    return FALSE;
  idle_connections_reported = idle;
  if (machine_log_json_enabled())
  {
    gchar *idle_text = g_strdup_printf("%u", idle);
    gchar *total_text = g_strdup_printf("%u", num_threads);
    gchar *threshold_text = g_strdup_printf("%u", idle_connection_log_threshold);
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "idle connections changed",
        "EVENT", "idle_connections",
        "PHASE", "restore",
        "STATUS", idle > 0 ? "idle" : "busy",
        "IDLE_CONNECTIONS", idle_text,
        "TOTAL_CONNECTIONS", total_text,
        "IDLE_THRESHOLD_SECONDS", threshold_text,
        NULL);
    g_free(idle_text);
    g_free(total_text);
    g_free(threshold_text);
  }
  else
  {
    g_message("Idle connections: %u of %u connections have been waiting for work for more than %u seconds", idle, num_threads, idle_connection_log_threshold);
  }
  return TRUE;
}

static void *idle_connection_monitor(void *data)
{
  (void)data;
  g_mutex_lock(&idle_monitor_mutex);
  while (!idle_monitor_stop)
  {
    gint64 wake = g_get_monotonic_time() + G_USEC_PER_SEC;
    if (g_cond_wait_until(&idle_monitor_cond, &idle_monitor_mutex, wake))
      continue;
    g_mutex_unlock(&idle_monitor_mutex);
    check_idle_connections(g_get_monotonic_time());
    g_mutex_lock(&idle_monitor_mutex);
  }
  g_mutex_unlock(&idle_monitor_mutex);
  return NULL;
}

void start_idle_connection_monitor()
{
  if (idle_connection_log_threshold == 0 || idle_monitor_thread != NULL)
    return;
  idle_monitor_stop = FALSE;
  idle_connections_reported = 0;
  idle_monitor_thread = m_thread_new("mon_idle", idle_connection_monitor, NULL, "Idle connection monitor thread could not be created");
}

void stop_idle_connection_monitor()
{
  if (idle_monitor_thread == NULL)
    return;
  g_mutex_lock(&idle_monitor_mutex);
  idle_monitor_stop = TRUE;
  g_cond_signal(&idle_monitor_cond);
  g_mutex_unlock(&idle_monitor_mutex);
  g_thread_join(idle_monitor_thread);
  idle_monitor_thread = NULL;
}

static void free_replay_statement(gpointer data)
{
  g_string_free((GString *)data, TRUE);
}

struct connection_data *new_connection_data(MYSQL *thrconn)
{
  struct connection_data *cd = g_new(struct connection_data, 1);
  if (thrconn)
    cd->thrconn = thrconn;
  else
  {
    cd->thrconn = mysql_init(NULL);
    m_connect(cd->thrconn);
  }
  cd->current_database = NULL;
  cd->connection_id = mysql_thread_id(cd->thrconn);
  cd->ready = g_async_queue_new();
  cd->queue = NULL;
  cd->in_use = g_mutex_new();
  cd->transaction = FALSE;
  cd->replay = g_ptr_array_new_with_free_func(free_replay_statement);
  cd->replay_size = 0;
  cd->load_data_command = NULL;
  trace("Executing set session");
  execute_gstring(cd->thrconn, set_session);
  execute_aws_session_setup(cd->thrconn);
  if (aws_session_commands != NULL && aws_session_commands->len > 0)
    execute_gstring(cd->thrconn, aws_session_commands);
  return_connection_to_pool(cd);
  return cd;
}
struct io_restore_result *new_io_restore_result()
{
  struct io_restore_result *iors = g_new(struct io_restore_result, 1);
  iors->result = g_async_queue_new();
  iors->restore = g_async_queue_new();
  return iors;
}

int restore_data_from_mysqldump_file(struct thread_data *td, const char *filename, gboolean is_schema, struct database *use_database, enum restore_job_statement_type restore_job_statement_type);
int restore_data_from_mydumper_file(struct thread_data *td, const char *filename, gboolean is_schema, struct database *use_database, enum restore_job_statement_type restore_job_statement_type);

void initialize_connection_pool()
{
  if (mysqldump)
    restore_data_from_file = &restore_data_from_mysqldump_file;
  else
    restore_data_from_file = &restore_data_from_mydumper_file;

  guint n = 0;
  connection_pool = g_async_queue_new();
  restore_queues = g_async_queue_new();
  free_results_queue = g_async_queue_new();
  struct io_restore_result *iors = NULL;
  restore_threads = g_new(GThread *, num_threads);
  for (n = 0; n < num_threads; n++)
  {
    iors = new_io_restore_result();
    g_async_queue_push(restore_queues, iors);
  }
  for (n = 0; n < 8 * num_threads; n++)
  {
    g_async_queue_push(free_results_queue, new_statement());
  }
}

void start_connection_pool()
{
  guint n = 0;
  for (n = 0; n < num_threads; n++)
  {
    restore_threads[n] = m_thread_new("myloader_conn", (GThreadFunc)restore_thread, NULL, "Restore thread could not be created");
  }
  start_idle_connection_monitor();
}

void wait_restore_threads_to_close()
{
  guint                   n = 0;
  struct connection_data *cd = NULL;
  stop_idle_connection_monitor();
  for (n = 0; n < num_threads; n++)
  {
    cd = g_async_queue_pop(connection_pool);
    g_async_queue_push(cd->ready, &end_restore_thread);
  }
  for (n = 0; n < num_threads; n++)
    g_thread_join(restore_threads[n]);
}

void reconnect_connection_data(struct connection_data *cd)
{
  if (cd->thrconn != NULL)
    mysql_close(cd->thrconn);
  cd->thrconn = mysql_init(NULL);
  m_connect(cd->thrconn);
  cd->connection_id = mysql_thread_id(cd->thrconn);
  execute_use(cd);
  execute_gstring(cd->thrconn, set_session);
  execute_aws_session_setup(cd->thrconn);
  if (aws_session_commands != NULL && aws_session_commands->len > 0)
    execute_gstring(cd->thrconn, aws_session_commands);
}

gboolean release_idle_connection_if_possible()
{
  struct connection_data *cd = g_async_queue_try_pop(connection_pool);
  if (cd == NULL)
    return FALSE;

  close_idle_connection(cd);
  g_async_queue_push(connection_pool, cd);
  return TRUE;
}

/* Issue #1925: InnoDB rolls back the whole transaction on a deadlock, and a
 * failed COMMIT (deadlock, Galera/Group Replication certification failure)
 * leaves nothing committed. Retrying only the failing statement would silently
 * lose every earlier statement of the transaction, so the statements executed
 * since START TRANSACTION are kept and replayed in a new transaction, up to
 * --retry-count times, waiting --retry-wait milliseconds times the attempt
 * number between attempts. --max-transaction-size bounds the kept statements. */

static gboolean transaction_rolled_back(guint error_code)
{
  return error_code == ER_LOCK_DEADLOCK ||
         error_code == 1180 ||  // ER_ERROR_DURING_COMMIT
         error_code == 3101;    // ER_TRANSACTION_ROLLBACK_DURING_COMMIT (Group Replication)
}

/* --ignore-errors=ALL does not cover a transaction that the server rolled back:
 * it is replayed as without --ignore-errors. An error number given explicitly is
 * still ignored, as before. */
static gboolean restore_should_ignore_error(struct connection_data *cd, guint error_code)
{
  if (!should_ignore_error_code(error_code))
    return FALSE;
  if (ignore_errors_set != NULL && g_hash_table_contains(ignore_errors_set, GINT_TO_POINTER(error_code)))
    return TRUE;
  return !(cd->transaction && transaction_rolled_back(error_code));
}

static gboolean is_load_data_statement(GString *data)
{
  return g_strstr_len(data->str, data->len < 64 ? data->len : 64, "LOAD DATA ") != NULL;
}

static void reset_transaction_replay(struct connection_data *cd)
{
  g_ptr_array_set_size(cd->replay, 0);
  cd->replay_size = 0;
}

/* Re-executes the rolled back transaction: START TRANSACTION, every statement
 * executed since the previous one, then the pending statement (if any) and the
 * COMMIT (if requested). Retries while the server keeps rolling it back. */
static gboolean replay_transaction(struct connection_data *cd, GString *pending, gboolean commit)
{
  guint attempt, i;
  for (attempt = 1; attempt <= retry_count; attempt++)
  {
    g_atomic_int_inc(&(detailed_errors.retries));
    g_warning("Thread %ld using connection %ld: transaction rolled back by the server, replaying its %u statements (attempt %u of %u)",
        cd->thread_id, cd->connection_id, cd->replay->len + (pending ? 1 : 0), attempt, retry_count);
    if (mysql_query(cd->thrconn, "START TRANSACTION"))
      goto failed;
    for (i = 0; i < cd->replay->len; i++)
    {
      GString *statement = g_ptr_array_index(cd->replay, i);
      if (mysql_real_query(cd->thrconn, statement->str, statement->len))
        goto failed;
    }
    if (pending && mysql_real_query(cd->thrconn, pending->str, pending->len))
      goto failed;
    if (commit && mysql_query(cd->thrconn, "COMMIT"))
      goto failed;
    return TRUE;
  failed:
    g_warning("Thread %ld using connection %ld - ERROR %d: Transaction replay failed: %s",
        cd->thread_id, cd->connection_id, mysql_errno(cd->thrconn), mysql_error(cd->thrconn));
    if (!transaction_rolled_back(mysql_errno(cd->thrconn)))
    {
      // The transaction may still be open with part of the statements applied.
      mysql_query(cd->thrconn, "ROLLBACK");
      return FALSE;
    }
    g_usleep((gulong)attempt * retry_wait * 1000);
  }
  return FALSE;
}

int m_commit(struct connection_data *cd)
{
  int r = 0;
  if (mysql_query(cd->thrconn, "COMMIT"))
  {
    guint en = mysql_errno(cd->thrconn);
    g_warning("Thread %ld using connection %ld - ERROR %d: COMMIT failed: %s", cd->thread_id, cd->connection_id, en, mysql_error(cd->thrconn));
    if (!transaction_rolled_back(en))
    {
      // With the connection lost, the COMMIT may have been applied: replaying could duplicate rows.
      g_critical("Thread %ld using connection %ld: COMMIT failed and the transaction can not be safely replayed, its %u statements may not have been restored",
          cd->thread_id, cd->connection_id, cd->replay->len);
      errors++;
      r = 2;
    }
    else if (!replay_transaction(cd, NULL, TRUE))
    {
      g_critical("Thread %ld using connection %ld: COMMIT failed and the transaction could not be replayed, its %u statements were not restored",
          cd->thread_id, cd->connection_id, cd->replay->len);
      errors++;
      r = 2;
    }
  }
  reset_transaction_replay(cd);
  return r;
}

int m_commit_and_start_transaction(struct connection_data *cd, guint *query_counter)
{
  int e = m_commit(cd);
  if (e)
    return e;
  if (query_counter)
    *query_counter = 0;
  m_query_warning(cd->thrconn, "START TRANSACTION", "START TRANSACTION failed");
  return 0;
}

static void add_to_transaction_replay(struct connection_data *cd, GString *data, guint *query_counter)
{
  if (!cd->transaction)
    return;
  if (retry_count > 0 && is_load_data_statement(data))
  {
    // A LOAD DATA can not be replayed (its FIFO is consumed), so it closes the transaction.
    m_commit_and_start_transaction(cd, query_counter);
    return;
  }
  // Without retries there is nothing to replay: only the size is needed.
  if (retry_count > 0)
    g_ptr_array_add(cd->replay, g_string_new_len(data->str, data->len));
  cd->replay_size += data->len;
}

/* A transaction ends when --queries-per-transaction statements were executed or
 * when the next statement would make it bigger than --max-transaction-size,
 * which also bounds the memory kept to replay it. */
static void commit_if_transaction_too_big(struct connection_data *cd, GString *data, guint *query_counter)
{
  if (cd->transaction && cd->replay_size > 0 &&
      cd->replay_size + data->len > (guint64)max_transaction_size * 1024 * 1024)
    m_commit_and_start_transaction(cd, query_counter);
}

// The first try may have read the FIFO: without a new command writing in it,
// the next one would wait forever to open it
static void restart_load_data_command(struct load_data_command *ldc)
{
  kill(ldc->pid, SIGKILL);
  g_free(wait_command(ldc->pid));
  ldc->pid = execute_file_per_thread(ldc->filename, ldc->fifo, ldc->command);
}

static int restore_data_in_gstring_by_statement(struct connection_data *cd, GString *data, gboolean is_schema, guint *query_counter, const gchar *filename, guint offset_line, guint current_offset_line)
{
  gboolean ignored = FALSE;
  if (!dry_run)
  {
    commit_if_transaction_too_big(cd, data, query_counter);
    guint en = mysql_real_query(cd->thrconn, data->str, data->len);
    if (en)
    {
      ignored = restore_should_ignore_error(cd, mysql_errno(cd->thrconn));
      if (machine_log_json_enabled())
      {
        gchar *thread_id = g_strdup_printf("%lu", cd->thread_id);
        gchar *connection_id = g_strdup_printf("%lu", cd->connection_id);
        gchar *mysql_errno_text = g_strdup_printf("%u", mysql_errno(cd->thrconn));
        machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_WARNING,
            "MESSAGE", ignored ? "restore statement failed, error ignored" : "restore statement failed",
            "EVENT", "restore_sql",
            "PHASE", is_schema ? "restore_schema" : "restore_data",
            "STATUS", ignored ? "ignored" : "failed",
            "THREAD_ID", thread_id,
            "CONNECTION_ID", connection_id,
            "MYSQL_ERRNO", mysql_errno_text,
            "SQLSTATE", mysql_sqlstate(cd->thrconn),
            "FILENAME", filename ? filename : "",
            // The rows of a data statement may hold sensitive values: they are never logged
            "STATEMENT", is_schema ? data->str : "",
            "RETRYABLE", ignored ? "false" : "true",
            "FATAL", "false",
            NULL);
        g_free(thread_id);
        g_free(connection_id);
        g_free(mysql_errno_text);
      }
      if (ignored)
      {
        // Only the error and where it is, the file and its lines: the statement may hold sensitive values
        const gchar *file = filename ? filename : "the statement";
        gchar       *location = current_offset_line > offset_line
                                    ? g_strdup_printf("lines %u to %u of %s", offset_line, current_offset_line, file)
                                    : g_strdup_printf("line %u of %s", offset_line, file);
        g_warning("Thread %ld using connection %ld - ERROR %d ignored by --ignore-errors: %s, in %s", cd->thread_id, cd->connection_id, mysql_errno(cd->thrconn), mysql_error(cd->thrconn), location);
        g_free(location);
        count_ignored_error();
      }
      else if (is_schema)
        g_warning("Thread %ld using connection %ld - ERROR %d: Error occurs between lines: %d and %d: %s\n%s", cd->thread_id, cd->connection_id, mysql_errno(cd->thrconn), offset_line, current_offset_line, mysql_error(cd->thrconn), data->str);
      else
      {
        g_warning("Thread %ld using connection %ld - ERROR %d: Error occurs between lines: %d and %d: %s", cd->thread_id, cd->connection_id, mysql_errno(cd->thrconn), offset_line, current_offset_line, mysql_error(cd->thrconn));
      }

      if (!ignored && cd->transaction && transaction_rolled_back(mysql_errno(cd->thrconn)))
      {
        // The server rolled back the whole transaction, not only this statement.
        if (is_load_data_statement(data) || !replay_transaction(cd, data, FALSE))
        {
          g_critical("Thread %ld using connection %ld: Error occurs between lines: %d and %d: the transaction was rolled back and could not be replayed",
              cd->thread_id, cd->connection_id, offset_line, current_offset_line);
          errors++;
          reset_transaction_replay(cd);
          return 1;
        }
      }
      else if (!ignored && mysql_errno(cd->thrconn) != 0)
      {
        /* Ping and reconnect overwrite the error that caused the restore to fail. */
        guint  original_errno = mysql_errno(cd->thrconn);
        gulong original_connection_id = cd->connection_id;
        gchar  original_error[MYSQL_ERRMSG_SIZE], original_sqlstate[6];
        g_strlcpy(original_error, mysql_error(cd->thrconn), sizeof(original_error));
        g_strlcpy(original_sqlstate, mysql_sqlstate(cd->thrconn), sizeof(original_sqlstate));
        if (mysql_ping(cd->thrconn))
        {
          if (!is_schema && commit_count > 1)
          {
            if (machine_log_json_enabled())
            {
              gchar *thread_id = g_strdup_printf("%lu", cd->thread_id);
              gchar *connection_id = g_strdup_printf("%lu", original_connection_id);
              gchar *mysql_errno_text = g_strdup_printf("%u", original_errno);
              machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_CRITICAL,
                  "MESSAGE", "restore connection lost",
                  "EVENT", "restore_sql",
                  "PHASE", "restore_data",
                  "STATUS", "failed",
                  "THREAD_ID", thread_id,
                  "CONNECTION_ID", connection_id,
                  "MYSQL_ERRNO", mysql_errno_text,
                  "SQLSTATE", original_sqlstate,
                  "RETRYABLE", "false",
                  "FATAL", "true",
                  NULL);
              g_free(thread_id);
              g_free(connection_id);
              g_free(mysql_errno_text);
            }
            /* Stop before reconnecting: replaying only this statement loses the transaction. */
            g_warning("Thread %ld using connection %ld - ERROR %u (SQLSTATE %s): %s. Stopping restore: connection lost during an active transaction (lines %u-%u)",
                cd->thread_id, original_connection_id, original_errno, original_sqlstate, original_error, offset_line, current_offset_line);
            errors++;
            exit(EXIT_FAILURE);
          }
          reconnect_connection_data(cd);
        }

        g_atomic_int_inc(&(detailed_errors.retries));
        if (cd->load_data_command)
          restart_load_data_command(cd->load_data_command);
        if (mysql_real_query(cd->thrconn, data->str, data->len))
        {
          if (machine_log_json_enabled())
          {
            gchar *thread_id = g_strdup_printf("%lu", cd->thread_id);
            gchar *connection_id = g_strdup_printf("%lu", cd->connection_id);
            gchar *mysql_errno_text = g_strdup_printf("%u", mysql_errno(cd->thrconn));
            machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_CRITICAL,
                "MESSAGE", "restore retry failed",
                "EVENT", "restore_sql",
                "PHASE", is_schema ? "restore_schema" : "restore_data",
                "STATUS", "failed",
                "THREAD_ID", thread_id,
                "CONNECTION_ID", connection_id,
                "MYSQL_ERRNO", mysql_errno_text,
                "SQLSTATE", mysql_sqlstate(cd->thrconn),
                "FILENAME", filename ? filename : "",
                "STATEMENT", is_schema ? data->str : "",
                "RETRYABLE", "false",
                "FATAL", "true",
                NULL);
            g_free(thread_id);
            g_free(connection_id);
            g_free(mysql_errno_text);
          }
          if (is_schema)
            g_critical("Thread %ld using connection %ld - ERROR %d: Error occurs between lines: %d and %d: %s\n%s", cd->thread_id, cd->connection_id, mysql_errno(cd->thrconn), offset_line, current_offset_line, mysql_error(cd->thrconn), data->str);
          else
          {
            g_critical("Thread %ld using connection %ld - ERROR %d: Error occurs between lines: %d and %d: %s", cd->thread_id, cd->connection_id, mysql_errno(cd->thrconn), offset_line, current_offset_line, mysql_error(cd->thrconn));
          }
          errors++;
          return 1;
        }
      }
    }
  }
  if (query_counter)
    *query_counter = *query_counter + 1;
  // A replayed transaction would fail again on an ignored statement
  if (!dry_run && !ignored)
    add_to_transaction_replay(cd, data, query_counter);
  g_string_set_size(data, 0);
  return 0;
}

void setup_connection(struct connection_data *cd, struct thread_data *td, struct io_restore_result *io_restore_result, gboolean start_transaction, struct database *use_database, GString *header)
{
  if (cd->thrconn == NULL)
  {
    cd->thrconn = mysql_init(NULL);
    m_connect(cd->thrconn);
    cd->connection_id = mysql_thread_id(cd->thrconn);
    cd->current_database = NULL;
    execute_gstring(cd->thrconn, set_session);
    execute_aws_session_setup(cd->thrconn);
    if (aws_session_commands != NULL && aws_session_commands->len > 0)
      execute_gstring(cd->thrconn, aws_session_commands);
  }
  trace("Thread %d: Connection %ld granted", td->thread_id, cd->connection_id);
  if (mysql_ping(cd->thrconn))
  {
    if (machine_log_json_enabled())
    {
      gchar *thread_id = g_strdup_printf("%d", td->thread_id);
      gchar *connection_id = g_strdup_printf("%ld", cd->connection_id);
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_WARNING,
          "MESSAGE", "connection failed",
          "EVENT", "restore_connection",
          "PHASE", "restore_data",
          "STATUS", "failed",
          "THREAD_ID", thread_id,
          "CONNECTION_ID", connection_id,
          "RETRYABLE", "true",
          "FATAL", "false",
          NULL);
      g_free(thread_id);
      g_free(connection_id);
    }
    g_warning("Thread %d: Connection %ld failed", td->thread_id, cd->connection_id);
    reconnect_connection_data(cd);
    if (machine_log_json_enabled())
    {
      gchar *thread_id = g_strdup_printf("%d", td->thread_id);
      gchar *connection_id = g_strdup_printf("%ld", cd->connection_id);
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "new connection established",
          "EVENT", "restore_connection",
          "PHASE", "restore_data",
          "STATUS", "finished",
          "THREAD_ID", thread_id,
          "CONNECTION_ID", connection_id,
          NULL);
      g_free(thread_id);
      g_free(connection_id);
    }
    g_warning("Thread %d: New connection %ld established", td->thread_id, cd->connection_id);
  }
  cd->thread_id = td->thread_id;
  cd->transaction = start_transaction;
  reset_transaction_replay(cd);
  if (use_database)
    execute_use_if_needs_to(cd, use_database, "request_another_connection");
  if (td)
  {
    td->granted_connections++;
  }

  if (cd->transaction)
    m_query_warning(cd->thrconn, "START TRANSACTION", "START TRANSACTION failed");

  cd->queue = io_restore_result;
  if (header)
    execute_gstring(cd->thrconn, header);
  g_async_queue_push(cd->ready, cd->queue);
}

struct connection_data *wait_for_available_restore_thread(struct thread_data *td, gboolean start_transaction, struct database *use_database)
{
  struct connection_data *cd = g_async_queue_pop(connection_pool);
  setup_connection(cd, td, g_async_queue_pop(restore_queues), start_transaction, use_database, NULL);
  return cd;
}

extern gboolean control_job_ended;
gboolean        request_another_connection(struct thread_data *td, struct io_restore_result *io_restore_result, gboolean start_transaction, struct database *use_database, GString *header)
{
  if (control_job_ended && td->granted_connections < td->dbt->max_threads && td->dbt->count == 0)
  {  // Perf: Use cached count
    g_assert(header);
    struct connection_data *cd = g_async_queue_try_pop(connection_pool);
    if (cd)
    {
      setup_connection(cd, td, io_restore_result, start_transaction, use_database, header);
      return TRUE;
    }
  }
  return FALSE;
}

static int restore_insert(struct connection_data *cd, struct thread_data *td, GString *data, guint *query_counter, const gchar *filename, guint offset_line, struct db_table *dbt)
{
  // Perf: Find "VALUES" using strstr (only once, not in hot loop)
  char *next_line = strstr(data->str, "VALUES");
  if (next_line == NULL)
    return 0;
  next_line += 6;  // Skip past "VALUES"

  guint  prefix_len = next_line - data->str;
  char  *insert_statement_prefix = g_strndup(data->str, prefix_len);
  int    r = 0;
  guint  tr = 0, current_offset_line = offset_line - 1;
  gchar *current_line = next_line;

  if ((insert_ignore || dbt->checkpoint_ignore) && g_str_has_prefix(insert_statement_prefix, "INSERT INTO "))
  {
    gchar *ignore_prefix = g_strconcat("INSERT IGNORE", insert_statement_prefix + strlen("INSERT"), NULL);
    g_free(insert_statement_prefix);
    insert_statement_prefix = ignore_prefix;
    prefix_len = strlen(insert_statement_prefix);
  }

  // Perf: Calculate remaining length for bounded searches
  gchar *data_end = data->str + data->len;
  gssize remaining = data_end - current_line;

  // Perf: Use memchr instead of g_strstr_len for newline search (SIMD-optimized)
  next_line = (remaining > 0) ? memchr(current_line, '\n', remaining) : NULL;

  GString *new_insert = g_string_sized_new(prefix_len + 4096);  // Larger initial size
  guint    current_rows = 0;
  do
  {
    current_rows = 0;
    g_string_set_size(new_insert, 0);
    g_string_printf(new_insert, "/* Completed: %" G_GUINT64_FORMAT "%% */ ", dbt->rows > 0 ? dbt->rows_inserted * 100 / dbt->rows : 0);
    // Perf: Use append_len with known prefix length
    g_string_append_len(new_insert, insert_statement_prefix, prefix_len);
    guint line_len = 0;
    do
    {
      // Perf: Direct append without g_strndup + strlen + g_free
      // The length is already known: next_line - current_line
      line_len = next_line - current_line;
      g_string_append_len(new_insert, current_line, line_len);
      current_rows++;
      current_line = next_line + 1;
      // Perf: Update remaining length and use memchr (16-32x faster than g_strstr_len)
      remaining = data_end - current_line;
      next_line = (remaining > 0) ? memchr(current_line, '\n', remaining) : NULL;
      current_offset_line++;
    } while ((rows == 0 || current_rows < rows) && next_line != NULL);
    if (current_rows > 1 || (current_rows == 1 && line_len > 0))
    {
      // --max-transaction-size is checked for every statement in restore_data_in_gstring_by_statement.
      tr += restore_data_in_gstring_by_statement(cd, new_insert, FALSE, query_counter, filename, offset_line, current_offset_line);
      g_usleep(throttle_time);
      table_lock(dbt);
      dbt->rows_inserted += current_rows;
      table_unlock(dbt);
      if (cd->transaction && *query_counter >= commit_count)
      {
        tr += m_commit_and_start_transaction(cd, query_counter);
      }

      if (tr > 0)
      {
        emit_restore_file_event(G_LOG_LEVEL_CRITICAL,
            "split insert failed",
            "restore_insert", "restore_data", "failed",
            td, cd, NULL, offset_line, current_offset_line,
            mysql_errno(cd->thrconn));
        g_error("Thread %d with connection %ld: Error occurs between lines: %d and %d in a splited INSERT: %s", td->thread_id, cd->connection_id, offset_line, current_offset_line, mysql_error(cd->thrconn));
      }
      if (mysql_warning_count(cd->thrconn))
      {
        emit_restore_file_event(G_LOG_LEVEL_WARNING,
            "insert warnings found",
            "restore_insert", "restore_data", "warning",
            td, cd, NULL, offset_line, current_offset_line,
            mysql_warning_count(cd->thrconn));
        g_warning("Thread %d with connection %ld: Warnings found during INSERT between lines: %d and %d: %s", td->thread_id, cd->connection_id, offset_line, current_offset_line, show_warnings_if_possible(cd->thrconn));
        detailed_errors.data_warnings += mysql_warning_count(cd->thrconn);
      }
    }
    else
      tr = 0;
    r += tr;
    offset_line = current_offset_line + 1;
    current_line++;  // remove trailing ,
  } while (next_line != NULL);
  cd = NULL;
  g_string_free(new_insert, TRUE);
  g_free(insert_statement_prefix);
  return r;
}

void *restore_thread(MYSQL *thrconn)
{
  struct connection_data *cd = new_connection_data(thrconn);
  struct statement       *ir = NULL;
  guint                   query_counter = 0;
  //  g_mutex_lock(cd->in_use);
  while (1)
  {
    cd->queue = g_async_queue_pop(cd->ready);
    if (cd->queue->restore == NULL)
      break;
    while (1)
    {
      ir = g_async_queue_pop(cd->queue->restore);
      if (ir->kind_of_statement == CLOSE)
      {
        trace("Releasing connection: %ld", cd->connection_id);
        if (cd->transaction)
          m_commit(cd);
        // The transaction ends with the file, so the next file must start counting from zero.
        query_counter = 0;
        g_async_queue_push(cd->queue->result, ir);
        cd->queue = NULL;
        ir = NULL;
        break;
      }
      if (ir->kind_of_statement == INSERT)
      {
        ir->result = restore_insert(cd, ir->td, ir->buffer, &query_counter, ir->filename, ir->preline, ir->dbt);
        if (ir->result > 0)
        {
          ir->error = g_strdup(mysql_error(cd->thrconn));
          ir->error_number = mysql_errno(cd->thrconn);
          emit_restore_file_event(max_errors && errors > max_errors ? G_LOG_LEVEL_CRITICAL : G_LOG_LEVEL_CRITICAL,
              "restore statement processing failed",
              "restore_statement", ir->filename == NULL ? "restore_data" : "restore_file",
              "failed", ir->td, cd, ir->filename, ir->preline, 0,
              mysql_errno(cd->thrconn));
          // FIXME: CLI option for max_errors (and AUTO for --identifier-quote-character), test
          // TODO: max_errrors is not being used at the moment
          if (max_errors && errors > max_errors)
          {
            if (ir->filename == NULL)
            {
              m_critical("Error occurs processing statement: %s", mysql_error(cd->thrconn));
            }
            else
            {
              m_critical("Error occurs starting at line: %d on file %s: %s", ir->preline, ir->filename, mysql_error(cd->thrconn));
            }
          }
          else
          {
            if (ir->filename == NULL)
            {
              g_critical("Error occurs processing statement: %s", mysql_error(cd->thrconn));
            }
            else
            {
              g_critical("Error occurs between lines: %d on file %s: %s", ir->preline, ir->filename, mysql_error(cd->thrconn));
            }
          }
        }
        g_async_queue_push(cd->queue->result, ir);
      }
      else
      {
        // Only INSERTs count towards --queries-per-transaction; SET headers and other statements do not.
        ir->result = restore_data_in_gstring_by_statement(cd, ir->buffer, ir->is_schema, NULL, ir->filename, ir->preline, 0);  // current_offset_line);
        if (ir->result > 0)
        {
          ir->error = g_strdup(mysql_error(cd->thrconn));
          ir->error_number = mysql_errno(cd->thrconn);
        }
        g_async_queue_push(cd->queue->result, ir);
      }
    }
    trace("Returning connection to pool: %ld", cd->connection_id);
    return_connection_to_pool(cd);
  }
  //  g_mutex_unlock(cd->in_use);
  return NULL;
}

/* Wait for LOAD DATA file (.dat) to be ready before processing.
 * Called when processing .sql file that contains LOAD DATA statement.
 *
 * Returns TRUE when the .dat file has been received.
 * Returns FALSE when every file has been received without it, as it
 * would then be waited for forever.
 *
 * Thread-safe: Uses condition variable for proper waiting semantics.
 */
static gboolean load_data_mutex_locate(gchar *filename)
{
  g_mutex_lock(load_data_list_mutex);
  struct load_data_sync *sync = g_hash_table_lookup(load_data_list, filename);

  if (sync == NULL)
  {
    if (load_data_list_closed)
    {
      g_mutex_unlock(load_data_list_mutex);
      return FALSE;
    }
    /* First time seeing this filename - create sync object and wait */
    sync = g_new0(struct load_data_sync, 1);
    sync->mutex = g_mutex_new();
    sync->cond = g_cond_new();
    sync->ready = FALSE;
    g_hash_table_insert(load_data_list, g_strdup(filename), sync);
  }
  g_mutex_unlock(load_data_list_mutex);

  /* Wait for .dat file to arrive, if it has not yet */
  g_mutex_lock(sync->mutex);
  while (!sync->ready)
  {
    g_cond_wait(sync->cond, sync->mutex);
  }
  gboolean received = !sync->missing;
  g_mutex_unlock(sync->mutex);
  return received;
}

/* Called once every file has been received: wakes the threads still waiting
 * for a .dat file, which will not arrive anymore, and makes later waits for
 * one fail at once instead of waiting forever.
 */
void close_load_data_list()
{
  GHashTableIter         iter;
  gpointer               key, value;
  struct load_data_sync *sync = NULL;

  g_mutex_lock(load_data_list_mutex);
  load_data_list_closed = TRUE;
  g_hash_table_iter_init(&iter, load_data_list);
  while (g_hash_table_iter_next(&iter, &key, &value))
  {
    sync = value;
    g_mutex_lock(sync->mutex);
    if (!sync->ready)
    {
      sync->missing = TRUE;
      sync->ready = TRUE;
      g_cond_broadcast(sync->cond);
    }
    g_mutex_unlock(sync->mutex);
  }
  g_mutex_unlock(load_data_list_mutex);
}

/* Signal that LOAD DATA file (.dat) is now available.
 * Called when .dat file is received in streaming mode.
 */
void release_load_data_as_it_is_close(gchar *filename)
{
  g_mutex_lock(load_data_list_mutex);
  struct load_data_sync *sync = g_hash_table_lookup(load_data_list, filename);

  if (sync == NULL)
  {
    /* .dat arrived before .sql - create sync object marked as ready */
    sync = g_new0(struct load_data_sync, 1);
    sync->mutex = g_mutex_new();
    sync->cond = g_cond_new();
    sync->ready = TRUE;
    g_hash_table_insert(load_data_list, g_strdup(filename), sync);
    g_mutex_unlock(load_data_list_mutex);
    return;
  }

  /* Signal any waiting threads that .dat is ready */
  g_mutex_lock(sync->mutex);
  sync->ready = TRUE;
  g_cond_broadcast(sync->cond);
  g_mutex_unlock(sync->mutex);
  g_mutex_unlock(load_data_list_mutex);
}

void free_statement(struct statement *statement)
{
  g_string_free(statement->buffer, TRUE);
  g_free(statement->error);
  g_free(statement);
}

struct statement *initialize_statement(struct statement *ir)
{
  ir->result = 0;
  ir->error_number = 0;
  ir->error = NULL;
  if (ir->buffer->allocated_len > statement_buffer_shrink_threshold)
  {
    g_string_free(ir->buffer, TRUE);
    ir->buffer = g_string_sized_new(STATEMENT_BUFFER_INITIAL_SIZE);
  }
  return ir;
}

struct statement *new_statement()
{
  struct statement *stmt = g_new0(struct statement, 1);
  stmt->buffer = g_string_sized_new(STATEMENT_BUFFER_INITIAL_SIZE);
  initialize_statement(stmt);
  stmt->filename = NULL;
  return stmt;
}

void assign_statement(struct statement *ir, struct thread_data *td, struct db_table *dbt, gchar *stmt, const gchar *filename, guint preline, gboolean is_schema, enum kind_of_statement kind_of_statement)
{
  initialize_statement(ir);
  g_assert(stmt);
  g_string_assign(ir->buffer, stmt);
  ir->filename = filename;
  ir->preline = preline;
  ir->is_schema = is_schema;
  ir->kind_of_statement = kind_of_statement;
  ir->dbt = dbt;
  ir->td = td;
}

guint process_result_vstatement_pop(GAsyncQueue *get_insert_result_queue, struct statement **ir, void log_fun(const char *, ...), const char *fmt, va_list args, void *g_async_queue_pop_fun(GAsyncQueue *))
{
  *ir = g_async_queue_pop_fun(get_insert_result_queue);
  if (*ir == NULL)
    return 0;
  if ((*ir)->kind_of_statement != CLOSE && (*ir)->result > 0)
  {
    gchar *c = g_strdup_vprintf(fmt, args);
    log_fun("%s: %s (%d)", c, (*ir)->error, (*ir)->error_number);
    g_free(c);
  }
  return (*ir)->result;
}

guint process_result_vstatement(GAsyncQueue *get_insert_result_queue, struct statement **ir, void log_fun(const char *, ...), const char *fmt, va_list args)
{
  return process_result_vstatement_pop(get_insert_result_queue, ir, log_fun, fmt, args, g_async_queue_pop);
}

guint process_result_statement(GAsyncQueue *get_insert_result_queue, struct statement **ir, void log_fun(const char *, ...), const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  guint r = process_result_vstatement(get_insert_result_queue, ir, log_fun, fmt, args);
  va_end(args);
  return r;
}

int restore_data_from_mysqldump_file(struct thread_data *td, const char *filename, gboolean is_schema, struct database *use_database, enum restore_job_statement_type restore_job_statement_type)
{
  FILE    *infile = NULL;
  gboolean eof = FALSE;
  GString *data = g_string_sized_new(is_schema ? 4096 : 65536);
  guint    line = 0, preline = 0;
  gchar   *path = g_build_filename(directory, filename, NULL);
  infile = myl_open(path, "r");

  g_log_set_always_fatal(G_LOG_LEVEL_ERROR | G_LOG_LEVEL_CRITICAL);

  if (!infile)
  {
    emit_restore_file_event(G_LOG_LEVEL_CRITICAL, "cannot open restore file",
        "restore_file", is_schema ? "restore_schema_file" : "restore_data_file",
        "failed", td, NULL, filename, 0, 0, errno);
    g_critical("cannot open file %s (%d)", filename, errno);
    errors++;
    return 1;
  }
  guint                   r = 0;
  struct connection_data *cd = wait_for_available_restore_thread(td, !is_schema && (commit_count > 1), use_database);
  g_assert(g_async_queue_length(cd->queue->restore) <= 0);
  g_assert(g_async_queue_length(cd->queue->result) <= 0);
  guint             i = 0;
  struct statement *ir = g_async_queue_pop(free_results_queue);
  gboolean          results_added = FALSE;
  gchar            *delimiter = g_strdup(DEFAULT_DELIMITER);
  while (eof == FALSE)
  {
    if (read_data(infile, data, &eof, &line))
    {
      if (g_str_has_prefix(data->str, "DELIMITER"))
      {
        g_free(delimiter);
        delimiter = g_strdup(&(data->str[10]));
        preline = line + 1;
        g_string_set_size(data, 0);
      }
      else if (g_strrstr(&data->str[data->len >= 5 ? data->len - 5 : 0], delimiter))
      {
        update_definer(data, replace_definer_str, skip_definer);
        if (restore_job_statement_type == VIEW)
          rewrite_view_statement(data, use_database, cd->thrconn->server_status & SERVER_STATUS_NO_BACKSLASH_ESCAPES);
        assign_statement(ir, td, td->dbt, data->str, filename, preline, is_schema, OTHER);
        g_async_queue_push(cd->queue->restore, ir);
        ir = NULL;
        process_result_statement(cd->queue->result, &ir, m_critical, "(2)Error occurs processing file %s", filename);
        r |= ir->result;

        g_string_set_size(data, 0);
        preline = line + 1;
        if (ir->result > 0)
        {
          emit_restore_file_event(G_LOG_LEVEL_CRITICAL, "restore file processing failed",
              "restore_file", is_schema ? "restore_schema_file" : "restore_data_file",
              "failed", td, cd, filename, preline, line, ir->error_number);
          g_critical("(1)Error occurs processing file %s", filename);
        }
      }
    }
    else
    {
      emit_restore_file_event(G_LOG_LEVEL_CRITICAL, "error reading restore file",
          "restore_file", is_schema ? "restore_schema_file" : "restore_data_file",
          "failed", td, cd, filename, line, 0, errno);
      g_critical("error reading file %s (%d)", filename, errno);
      errors++;
      return errno;
    }
  }
  struct io_restore_result *queue = cd->queue;
  g_async_queue_push(free_results_queue, ir);
  if (results_added)
  {
    for (i = 0; i < 7; i++)
    {
      process_result_statement(queue->result, &ir, m_critical, "(2)Error occurs processing file %s", filename);
      g_assert(ir->kind_of_statement != CLOSE);
      g_async_queue_push(free_results_queue, ir);
    }
  }
  for (; td->granted_connections > 0; td->granted_connections--)
  {
    g_async_queue_push(queue->restore, &release_connection_statement);
    process_result_statement(queue->result, &ir, m_critical, "(2)Error occurs processing file %s", filename);
    g_assert(ir->kind_of_statement == CLOSE);
  }
  g_async_queue_push(restore_queues, queue);

  g_string_free(data, TRUE);

  myl_close(filename, infile, TRUE);
  g_free(path);
  return r;
}

/* --format=CLICKHOUSE writes the rows to a .dat file of INSERT statements and
 * puts in the .sql file `INSERT INTO t FROM INFILE '<.dat>' FORMAT MySQLDump`,
 * which only clickhouse-client runs, as it reads the file on the client side.
 * Returns the .dat file name of such a statement in sql_filename, or NULL.
 * The statement names the .dat file without the compression extension, which
 * is the one of the .sql file: both are compressed the same way. */
static gchar *clickhouse_infile_filename(GString *data, const gchar *sql_filename)
{
  gchar *from = g_strstr_len(data->str, data->len, " FROM INFILE '");
  if (from == NULL || g_strstr_len(data->str, data->len, " FORMAT MySQLDump") == NULL)
    return NULL;
  from += strlen(" FROM INFILE '");
  gchar *to = strchr(from, '\'');
  if (to == NULL)
    return NULL;
  gchar       *dat = g_strndup(from, to - from);
  const gchar *extension = NULL;
  if (g_str_has_suffix(sql_filename, ZSTD_EXTENSION))
    extension = ZSTD_EXTENSION;
  else if (g_str_has_suffix(sql_filename, GZIP_EXTENSION))
    extension = GZIP_EXTENSION;
  if (extension != NULL && !g_str_has_suffix(dat, extension))
  {
    gchar *compressed = g_strconcat(dat, extension, NULL);
    g_free(dat);
    dat = compressed;
  }
  return dat;
}

int restore_data_from_mydumper_file(struct thread_data *td, const char *filename, gboolean is_schema, struct database *use_database, enum restore_job_statement_type restore_job_statement_type)
{
  FILE    *infile = NULL;
  gboolean eof = FALSE;
  GString *data = g_string_sized_new(is_schema ? 4096 : 65536);
  guint    line = 0, preline = 0;
  gchar   *path = g_build_filename(directory, filename, NULL);
  // The database encryption option is not portable between MySQL and MariaDB (issue #2367)
  table_option_modifier_func database_modifier =
      restore_job_statement_type == CREATE_DATABASE ? get_database_encryption_modifier(encryption_option_mode, get_product() == SERVER_TYPE_MARIADB) : NULL;
  infile = myl_open(path, "r");

  g_log_set_always_fatal(G_LOG_LEVEL_ERROR | G_LOG_LEVEL_CRITICAL);

  if (!infile)
  {
    emit_restore_file_event(G_LOG_LEVEL_CRITICAL, "cannot open restore file",
        "restore_file", is_schema ? "restore_schema_file" : "restore_data_file",
        "failed", td, NULL, filename, 0, 0, errno);
    g_critical("cannot open file %s (%d)", filename, errno);
    errors++;
    return 1;
  }
  guint                   r = 0;
  gchar                  *load_data_filename = NULL;
  gchar                  *load_data_fifo_filename = NULL;
  gchar                  *new_load_data_fifo_filename = NULL;
  struct connection_data *cd = wait_for_available_restore_thread(td, !is_schema && (commit_count > 1), use_database);
  g_assert(g_async_queue_length(cd->queue->restore) <= 0);
  g_assert(g_async_queue_length(cd->queue->result) <= 0);
  guint             i = 0;
  struct statement *ir = g_async_queue_pop(free_results_queue);
  gboolean          results_added = FALSE;
  GString          *header = g_string_sized_new(256);
  gboolean          rep = TRUE;
  GSList           *infiles = NULL, *restored_infiles = NULL;
  gchar            *infile_name = NULL, *next_infile_name = NULL;
  const char       *current_filename = filename;
read_file:
  while (eof == FALSE)
  {
    if (read_data(infile, data, &eof, &line))
    {
      rep = TRUE;
      if (((restore_job_statement_type == POST) ||
              (restore_job_statement_type == TRIGGER)) &&
          (data->str[data->len - 1] == '\n') && (data->str[data->len - 2] == ' '))
      {
        data->str[data->len - 2] = '\n';
        data->str[data->len - 1] = '\0';
        data->len = data->len - 1;
        rep = FALSE;
      }

      if (g_strrstr(&data->str[data->len >= 5 ? data->len - 5 : 0], ";\n") && rep)
      {
        if (restore_job_statement_type == VIEW)
          rewrite_view_statement(data, use_database, cd->thrconn->server_status & SERVER_STATUS_NO_BACKSLASH_ESCAPES);
        if (g_str_has_prefix(data->str, "CREATE"))
        {
          if (skip_definer)
            remove_definer(data);
          if (replace_definer_str)
            replace_definer_from_string(data, replace_definer_str);
        }
        if (g_strrstr_len(data->str, 6, "INSERT") && (next_infile_name = clickhouse_infile_filename(data, filename)) != NULL)
        {
          // Its INSERT statements are restored once this file is closed, so that
          // no two decompressor slots are held at once
          infiles = g_slist_append(infiles, next_infile_name);
          goto STMT_IGNORED;
        }
        else if (g_strrstr_len(data->str, 6, "INSERT"))
        {
          request_another_connection(td, cd->queue, cd->transaction, use_database, header);
          if (!results_added)
          {
            results_added = TRUE;
            struct statement *other_ir = NULL;
            for (i = 0; i < 7; i++)
            {
              other_ir = g_async_queue_pop(free_results_queue);
              g_async_queue_push(cd->queue->result, initialize_statement(other_ir));
            }
          }
          assign_statement(ir, td, td->dbt, data->str, current_filename, preline, FALSE, INSERT);
          g_async_queue_push(cd->queue->restore, ir);
          ir = NULL;
          process_result_statement(cd->queue->result, &ir, m_critical, "(2)Error occurs processing file %s", filename);
        }
        else if (g_strrstr_len(data->str, 10, "LOAD DATA "))
        {
          GString *new_data = NULL;
          // Perf: Use strchr instead of g_strstr_len for single-char search
          gchar *from = strchr(data->str, '\'');
          if (from == NULL)
            goto STMT_IGNORED;
          from++;
          gchar *to = strchr(from, '\'');
          if (to == NULL)
            goto STMT_IGNORED;
          load_data_filename = g_strndup(from, to - from);
          /* Wait for .dat file to be available (in streaming mode). In directory mode
             it is already on disk. This thread holds a decompressor slot and a
             connection while it waits, so whatever signals the .dat file must need
             neither: file_type_push() signals it on the filename workers. */
          if (stream && !load_data_mutex_locate(load_data_filename))
            m_critical("%s: the stream ended without %s, which its LOAD DATA statement reads", filename, load_data_filename);
          gchar **command = NULL;

          struct load_data_command ldc;

          gboolean is_fifo = get_command_and_basename(load_data_filename, &command, &load_data_fifo_filename);
          if (is_fifo)
          {
            if (load_data_tmp_directory != NULL)
            {
              new_data = g_string_new_len(data->str, from - data->str);
              g_string_append(new_data, load_data_tmp_directory);
              g_string_append_c(new_data, '/');
              g_string_append(new_data, from);
              // Perf: Use strchr instead of g_strstr_len for single-char search
              from = strchr(new_data->str, '\'');
              if (from)
                from++;
              g_string_free(data, TRUE);
              data = new_data;
              to = from ? strchr(from, '\'') : NULL;
            }
            // Perf: Cache strlen results instead of calling twice
            guint load_data_filename_len = strlen(load_data_filename);
            guint load_data_fifo_filename_len = strlen(load_data_fifo_filename);
            guint a = 0;
            for (; a < load_data_filename_len - load_data_fifo_filename_len; a++)
            {
              *to = ' ';
              to--;
            }
            *to = '\'';

            if (load_data_tmp_directory != NULL)
            {
              new_load_data_fifo_filename = g_strdup_printf("%s/%s", load_data_tmp_directory, load_data_fifo_filename);
              g_free(load_data_fifo_filename);
              load_data_fifo_filename = new_load_data_fifo_filename;
            }
            if (mkfifo(load_data_fifo_filename, 0666))
            {
              emit_restore_file_event(G_LOG_LEVEL_CRITICAL, "cannot create named pipe",
                  "restore_fifo", "restore_data_file", "failed",
                  td, cd, load_data_fifo_filename, 0, 0, errno);
              g_critical("cannot create named pipe %s (%d)", load_data_fifo_filename, errno);
            }
            ldc.filename = load_data_filename;
            ldc.fifo = load_data_fifo_filename;
            ldc.command = command;
            ldc.pid = execute_file_per_thread(load_data_filename, load_data_fifo_filename, command);
            cd->load_data_command = &ldc;
            release_load_data_as_it_is_close(load_data_fifo_filename);
            //              g_free(fifo_name);
          }

          if (insert_ignore || (td->dbt && td->dbt->checkpoint_ignore))
          {
            // mydumper writes INTO TABLE right after the file name, so neither REPLACE nor IGNORE is there yet
            gchar *into = strstr(data->str, " INTO TABLE ");
            if (into)
              g_string_insert(data, into - data->str + 1, "IGNORE ");
          }
          assign_statement(ir, td, td->dbt, data->str, filename, preline, FALSE, OTHER);
          g_async_queue_push(cd->queue->restore, ir);

          /*
          // Issue #2075: Schedule background thread to unlink FIFO after MySQL connects
          // This ensures automatic cleanup on crash without affecting LOAD DATA operation
          if (is_fifo) {
            schedule_load_data_fifo_unlink(load_data_fifo_filename, load_data_child_pid);
          }
          */
          ir = NULL;
          process_result_statement(cd->queue->result, &ir, m_critical, "(2)Error occurs processing file %s", filename);
          cd->load_data_command = NULL;
          if (is_fifo)
          {
            // Nothing read the file if the statement was not executed or its error was ignored
            gboolean restored = !dry_run && mysql_errno(cd->thrconn) == 0;
            if (!restored)
              kill(ldc.pid, SIGKILL);
            gchar *error = wait_command(ldc.pid);
            if (error && restored)
              m_critical("The command that reads %s failed, its content is not complete: %s", load_data_filename, error);
            g_free(error);
            if (stream && !no_delete)
              g_unlink(load_data_filename);
            m_remove0(NULL, load_data_fifo_filename);
          }
          else
            m_remove(NULL, load_data_filename);
        }
        else
        {
          // The SET statements of the header, run again on every connection
          // that joins the restore of the file: with version comment, or plain
          // (--header-set, servers that are not MySQL-like)
          if (header && (g_strrstr_len(data->str, 3, "/*!") || is_plain_set_statement(data->str)))
          {
            // Perf: Use data->len instead of strlen(data->str)
            if (should_ignore_set_statement(data))
            {
              goto STMT_IGNORED;
            }
            else
            {
              g_string_append(header, data->str);
            }
            /*
            gchar *from_equal=g_strstr_len(data->str, data->len, "=");
            if (from_equal && ignore_set_list ){
              *from_equal='\0';
              gchar * var_name=g_strrstr(data->str," ");
              var_name++;
              if (!is_in_ignore_set_list(var_name)) {
                *from_equal='=';
                g_string_append(header,data->str);
              }else{
                *from_equal='=';
                goto STMT_IGNORED;
              }
            }else{
              g_string_append(header,data->str);
            }
            */
          }
          else if (is_schema && !skip_set_statements && is_plain_set_statement(data->str) && should_ignore_set_statement(data))
          {
            // The SQL_MODE and TIME_ZONE of a trigger, routine or event
            goto STMT_IGNORED;
          }
          else
          {
            header = NULL;
            if (database_modifier)
              database_modifier(data);
          }
          assign_statement(ir, td, td->dbt, data->str, filename, preline, is_schema, OTHER);
          g_async_queue_push(cd->queue->restore, ir);
          ir = NULL;
          process_result_statement(cd->queue->result, &ir, m_critical, "(2)Error occurs processing file %s", filename);
        }

        r |= ir->result;
        if (ir->result > 0)
        {
          emit_restore_file_event(G_LOG_LEVEL_CRITICAL, "restore file processing failed",
              "restore_file", is_schema ? "restore_schema_file" : "restore_data_file",
              "failed", td, cd, filename, preline, line, ir->error_number);
          g_critical("(1)Error occurs processing file %s", filename);
        }

      STMT_IGNORED:
        g_string_set_size(data, 0);
        preline = line + 1;
      }
    }
    else
    {
      emit_restore_file_event(G_LOG_LEVEL_CRITICAL, "error reading restore file",
          "restore_file", is_schema ? "restore_schema_file" : "restore_data_file",
          "failed", td, cd, filename, line, 0, errno);
      g_critical("error reading file %s (%d)", filename, errno);
      errors++;
      return errno;
    }
  }
  if (infiles != NULL)
  {
    myl_close(current_filename, infile, TRUE);
    // Kept until the end: the statements restored in parallel point to it
    infile_name = infiles->data;
    infiles = g_slist_delete_link(infiles, infiles);
    restored_infiles = g_slist_prepend(restored_infiles, infile_name);
    if (stream && !load_data_mutex_locate(infile_name))
      m_critical("%s: the stream ended without %s, which its INSERT ... FROM INFILE statement reads", filename, infile_name);
    g_free(path);
    path = g_build_filename(directory, infile_name, NULL);
    current_filename = infile_name;
    infile = myl_open(path, "r");
    if (!infile)
      m_critical("cannot open file %s, which %s reads (%d)", infile_name, filename, errno);
    trace("Restoring the INSERT statements of %s, read by %s", infile_name, filename);
    eof = FALSE;
    line = 0;
    preline = 0;
    g_string_set_size(data, 0);
    goto read_file;
  }
  struct io_restore_result *queue = cd->queue;
  g_async_queue_push(free_results_queue, ir);
  if (results_added)
  {
    for (i = 0; i < 7; i++)
    {
      process_result_statement(queue->result, &ir, m_critical, "(2)Error occurs processing file %s", filename);
      g_assert(ir->kind_of_statement != CLOSE);
      g_async_queue_push(free_results_queue, ir);
    }
  }
  for (; td->granted_connections > 0; td->granted_connections--)
  {
    g_async_queue_push(queue->restore, &release_connection_statement);
    process_result_statement(queue->result, &ir, m_critical, "(2)Error occurs processing file %s", filename);
    g_assert(ir->kind_of_statement == CLOSE);
  }
  g_async_queue_push(restore_queues, queue);

  g_string_free(data, TRUE);
  g_free(load_data_filename);

  myl_close(current_filename, infile, TRUE);
  g_slist_free_full(restored_infiles, g_free);
  g_free(path);
  return r;
}

// return 0 means everything was ok
int restore_data_in_gstring_extended(struct thread_data *td, GString *data, gboolean is_schema, struct database *use_database, void log_fun(const char *, ...), const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  struct connection_data   *cd = wait_for_available_restore_thread(td, !is_schema && (commit_count > 1), use_database);
  struct io_restore_result *queue = cd->queue;
  cd = NULL;
  struct statement *ir = g_async_queue_pop(free_results_queue);
  int               i = 0;
  int               r = 0;
  if (data != NULL && data->len > 4)
  {
    gchar **line = g_strsplit(data->str, ";\n", -1);
    for (i = 0; i < (int)g_strv_length(line); i++)
    {
      if (strlen(line[i]) > 2)
      {
        assign_statement(ir, td, td->dbt, line[i], NULL, i, is_schema, OTHER);
        if (ir->error)
          g_free(ir->error);
        ir->error = NULL;
        g_async_queue_push(queue->restore, ir);
        r += process_result_vstatement(queue->result, &ir, log_fun, fmt, args);
      }
    }
    g_strfreev(line);
  }
  g_async_queue_push(free_results_queue, ir);
  g_async_queue_push(queue->restore, &release_connection_statement);
  td->granted_connections--;
  r += process_result_vstatement(queue->result, &ir, log_fun, fmt, args);
  g_assert(g_async_queue_length(queue->restore) <= 0);
  g_assert(g_async_queue_length(queue->result) <= 0);
  g_async_queue_push(restore_queues, queue);
  va_end(args);
  return r;
}

int restore_data_in_gstring(struct thread_data *td, GString *data, gboolean is_schema, struct database *use_database)
{
  return restore_data_in_gstring_extended(td, data, is_schema, use_database, m_warning, "Failed to execute statement", NULL);
}

// The object can be a view in the server and a table in the backup, and with
// --stream the file that says that it is a view can arrive later
gboolean is_view_in_server(struct thread_data *td, struct db_table *dbt)
{
  const gchar *database = dbt->database->target_database, *table = dbt->source_table_name;
  // In hexadecimal, as the names do not depend on the SQL_MODE nor on the character set
  gchar *hex_database = g_new(gchar, strlen(database) * 2 + 1);
  gchar *hex_table = g_new(gchar, strlen(table) * 2 + 1);
  mysql_hex_string(hex_database, database, strlen(database));
  mysql_hex_string(hex_table, table, strlen(table));
  gchar *query = g_strdup_printf("SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=X'%s' AND TABLE_NAME=X'%s' AND TABLE_TYPE='VIEW'", hex_database, hex_table);

  struct connection_data   *cd = wait_for_available_restore_thread(td, FALSE, dbt->database);
  struct io_restore_result *queue = cd->queue;
  struct M_ROW             *mr = m_store_result_row(cd->thrconn, query, m_critical, m_critical, "Not able to read the type of %s.%s", database, table);
  gboolean                  is_view = mr->row != NULL;
  m_store_result_row_free(mr);

  struct statement *ir = NULL;
  g_async_queue_push(queue->restore, &release_connection_statement);
  td->granted_connections--;
  process_result_statement(queue->result, &ir, m_critical, "Error releasing the connection");
  g_async_queue_push(restore_queues, queue);
  g_free(query);
  g_free(hex_database);
  g_free(hex_table);
  return is_view;
}
