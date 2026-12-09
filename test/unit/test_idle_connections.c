/* Issue #2356: log the number of pooled connections idle for too long. */
#include <glib.h>

#include "../../src/myloader/myloader_restore.c"

static MYSQL handles[3];
static guint json_events;
guint        num_threads = 0;
gboolean     machine_log_json = FALSE;

void         trace(const char *format, ...) { (void)format; }
void STDCALL mysql_close(MYSQL *conn) { g_assert_nonnull(conn); }
gboolean     machine_log_json_enabled(void) { return machine_log_json; }
void         machine_log_event(const gchar *log_domain, GLogLevelFlags log_level, ...)
{
  (void)log_domain;
  (void)log_level;
  json_events++;
}
GThread *m_thread_new(const gchar *title, GThreadFunc func, gpointer data, const gchar *error_text)
{
  (void)error_text;
  return g_thread_new(title, func, data);
}
void table_lock(struct db_table *dbt) { (void)dbt; }
void table_unlock(struct db_table *dbt) { (void)dbt; }

#define SEC G_USEC_PER_SEC

static void fill_pool(struct connection_data *slots, guint n, gint64 *idle_since)
{
  connection_pool = g_async_queue_new();
  for (guint i = 0; i < n; i++)
  {
    slots[i].thrconn = &handles[i];
    slots[i].connection_id = i + 1;
    slots[i].idle_since = idle_since[i];
    g_async_queue_push(connection_pool, &slots[i]);
  }
}

static void counts_only_connections_over_threshold(void)
{
  struct connection_data slots[3] = {{0}};
  gint64                 since[3] = {0, 60 * SEC, 100 * SEC};
  fill_pool(slots, 3, since);
  g_assert_cmpuint(count_idle_connections(110 * SEC, 60 * SEC), ==, 1);
  g_assert_cmpuint(count_idle_connections(160 * SEC, 60 * SEC), ==, 3);
  // The pool keeps its order, so the next connection given out is unchanged.
  g_assert_true(g_async_queue_try_pop(connection_pool) == &slots[0]);
  g_async_queue_unref(connection_pool);
}

static void closed_connections_are_not_idle(void)
{
  struct connection_data slots[2] = {{0}};
  gint64                 since[2] = {0, 0};
  fill_pool(slots, 2, since);
  set_connection_pool_idle_release(TRUE);
  g_assert_cmpuint(count_idle_connections(100 * SEC, 60 * SEC), ==, 0);
  set_connection_pool_idle_release(FALSE);
  g_async_queue_unref(connection_pool);
}

static void busy_connections_are_not_idle(void)
{
  struct connection_data slots[2] = {{0}};
  gint64                 since[2] = {0, 0};
  fill_pool(slots, 2, since);
  // A connection taken from the pool is working, however long it was idle before.
  g_assert_true(g_async_queue_try_pop(connection_pool) == &slots[0]);
  g_assert_cmpuint(count_idle_connections(100 * SEC, 60 * SEC), ==, 1);
  // Returning it restarts its idle time: only the other connection is still idle.
  return_connection_to_pool(&slots[0]);
  g_assert_cmpuint(count_idle_connections(g_get_monotonic_time() + 10 * SEC, 60 * SEC), ==, 1);
  g_async_queue_unref(connection_pool);
}

static void logs_only_when_the_count_changes(void)
{
  struct connection_data slots[2] = {{0}};
  gint64                 since[2] = {0, 30 * SEC};
  fill_pool(slots, 2, since);
  num_threads = 2;
  idle_connection_log_threshold = 60;
  idle_connections_reported = 0;
  g_assert_false(check_idle_connections(10 * SEC));
  g_test_expect_message(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE, "Idle connections: 1 of 2 connections have been waiting for work for more than 60 seconds");
  g_assert_true(check_idle_connections(70 * SEC));
  g_test_assert_expected_messages();
  g_assert_false(check_idle_connections(80 * SEC));
  g_test_expect_message(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE, "Idle connections: 2 of 2 *");
  g_assert_true(check_idle_connections(95 * SEC));
  g_test_assert_expected_messages();
  // Both connections start working again.
  g_assert_nonnull(g_async_queue_try_pop(connection_pool));
  g_assert_nonnull(g_async_queue_try_pop(connection_pool));
  g_test_expect_message(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE, "Idle connections: 0 of 2 *");
  g_assert_true(check_idle_connections(100 * SEC));
  g_test_assert_expected_messages();
  g_async_queue_unref(connection_pool);
}

static void json_log_event(void)
{
  struct connection_data slots[1] = {{0}};
  gint64                 since[1] = {0};
  fill_pool(slots, 1, since);
  idle_connections_reported = 0;
  json_events = 0;
  machine_log_json = TRUE;
  g_assert_true(check_idle_connections(100 * SEC));
  g_assert_cmpuint(json_events, ==, 1);
  machine_log_json = FALSE;
  g_async_queue_unref(connection_pool);
}

static void monitor_disabled_and_stoppable(void)
{
  connection_pool = g_async_queue_new();
  idle_connection_log_threshold = 0;
  start_idle_connection_monitor();
  g_assert_null(idle_monitor_thread);
  idle_connection_log_threshold = 60;
  start_idle_connection_monitor();
  g_assert_nonnull(idle_monitor_thread);
  gint64 begin = g_get_monotonic_time();
  stop_idle_connection_monitor();
  g_assert_null(idle_monitor_thread);
  // Stopping wakes the monitor instead of waiting for its next check.
  g_assert_cmpint(g_get_monotonic_time() - begin, <, SEC / 2);
  stop_idle_connection_monitor();
  g_async_queue_unref(connection_pool);
}

int main(int argc, char **argv)
{
  g_test_init(&argc, &argv, NULL);
  g_test_add_func("/idle-connections/threshold", counts_only_connections_over_threshold);
  g_test_add_func("/idle-connections/closed", closed_connections_are_not_idle);
  g_test_add_func("/idle-connections/busy", busy_connections_are_not_idle);
  g_test_add_func("/idle-connections/log-on-change", logs_only_when_the_count_changes);
  g_test_add_func("/idle-connections/json", json_log_event);
  g_test_add_func("/idle-connections/monitor", monitor_disabled_and_stoppable);
  return g_test_run();
}
