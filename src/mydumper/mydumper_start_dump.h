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

#ifndef _src_mydumper_mydumper_start_dump_h
#define _src_mydumper_mydumper_start_dump_h

#include <glib.h>

#define MAX_START_TRANSACTION_RETRIES 5
#define MYDUMPER "mydumper"

struct db_table;

enum sync_thread_lock_mode
{
  AUTO,
  FTWRL,
  LOCK_ALL,
  GTID,
  SNAP_CLONE,
  NO_LOCK,
  SAFE_NO_LOCK
};

enum replica_status_consistency
{
  REPLICA_STATUS_NOT_CONSISTENT,
  REPLICA_STATUS_CONSISTENT,
  REPLICA_STATUS_DUMPED_TABLES_ONLY
};

static inline const char *syncthreadlockmode2str(enum sync_thread_lock_mode stlm)
{
  switch (stlm)
  {
    case AUTO:
      return "AUTO";
    case FTWRL:
      return "FTWRL";
    case LOCK_ALL:
      return "LOCK_ALL";
    case GTID:
      return "GTID";
    case SNAP_CLONE:
      return "SNAP_CLONE";
    case NO_LOCK:
      return "NO_LOCK";
    case SAFE_NO_LOCK:
      return "SAFE_NO_LOCK";
  }
  g_assert(0);
  return 0;
}

struct MList
{
  GList  *list;
  GMutex *mutex;
  guint   count;  // Cached list length for O(1) access in hot paths
};

struct table_queuing
{
  GAsyncQueue  *queue;
  GAsyncQueue  *defer;
  GAsyncQueue  *request_chunk;
  struct MList *table_list;
  const char   *descr;
  // Threads consuming the queues, each one stops on its JOB_SHUTDOWN
  guint num_threads;
};

struct configuration
{
  char                 use_any_index;
  GAsyncQueue         *initial_queue;
  GAsyncQueue         *initial_completed_queue;
  GAsyncQueue         *schema_queue;
  struct table_queuing non_transactional;
  struct table_queuing transactional;
  GAsyncQueue         *post_data_queue;
  GAsyncQueue         *ready;
  GAsyncQueue         *ready_non_transactional_queue;
  GAsyncQueue         *db_ready;
  GAsyncQueue         *source_and_replica_status_queue;
  GAsyncQueue         *unlock_tables;
  GAsyncQueue         *pause_resume;
  GAsyncQueue         *gtid_pos_checked;
  GAsyncQueue         *are_all_threads_in_same_pos;
  GMainLoop           *loop;
  GString             *lock_tables_statement;
  GMutex              *mutex;
  int                  done;
};

void load_start_dump_entries(GOptionContext *context, GOptionGroup *filter_group);
void start_dump(struct configuration *conf);
void add_dump_signal_sources(struct configuration *conf);
void set_disk_limits(guint p_at, guint r_at);
void print_dbt_on_metadata_gstring(struct db_table *dbt, GString *data);

// #1876: how the replica SQL thread of a channel was handled, for the metadata
const gchar *replica_channel_sql_thread_note(const gchar *channel);

#endif
