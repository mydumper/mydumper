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

#include <glib/gstdio.h>
#include <mysql.h>

#include "myloader/myloader_process_file_type.h"

#include "myloader/myloader.h"
#include "myloader/myloader_common.h"
#include "myloader/myloader_control_job.h"
#include "myloader/myloader_database.h"
#include "myloader/myloader_global.h"
#include "myloader/myloader_process.h"
#include "myloader/myloader_restore.h"
#include "myloader/myloader_restore_job.h"
#include "myloader/myloader_worker_loader_main.h"
#include "myloader/myloader_worker_schema.h"

extern guint          schema_counter;
guint                 schema_processed_counter = 0;
GAsyncQueue          *process_file_type_queue = NULL;
struct configuration *process_file_type_conf;
guint                 process_file_type_num_threads = 4;
GThread             **process_file_type_workers;
void                 *process_file_type_worker(void *data);
guint                 amount_of_files = 0;
static GMutex        *restore_summary_mutex = NULL;
static guint64        restore_summary_bytes = 0;

static void reset_restore_summary(void)
{
  if (restore_summary_mutex == NULL)
  {
    restore_summary_mutex = g_mutex_new();
  }
  g_mutex_lock(restore_summary_mutex);
  restore_summary_bytes = 0;
  g_mutex_unlock(restore_summary_mutex);
  g_atomic_int_set(&amount_of_files, 0);
}

static void note_restore_summary_file(const gchar *filename)
{
  GStatBuf statbuf = {0};
  gchar   *path = NULL;

  if (restore_summary_mutex == NULL)
  {
    restore_summary_mutex = g_mutex_new();
  }

  if (filename == NULL)
  {
    return;
  }

  g_atomic_int_inc(&amount_of_files);
  path = g_path_is_absolute(filename) ? g_strdup(filename) : g_build_filename(directory, filename, NULL);
  if (path != NULL && g_stat(path, &statbuf) == 0 && S_ISREG(statbuf.st_mode))
  {
    g_mutex_lock(restore_summary_mutex);
    restore_summary_bytes += (guint64)statbuf.st_size;
    g_mutex_unlock(restore_summary_mutex);
  }
  g_free(path);
}

void initialize_process_file_type(struct configuration *c)
{
  process_file_type_conf = c;
  reset_restore_summary();
  gchar *metadata_partial_path = g_build_filename(directory, "metadata.partial.0", NULL);
  if (!stream && g_file_test(metadata_partial_path, G_FILE_TEST_IS_REGULAR))
    process_file_type_num_threads = 1;
  g_free(metadata_partial_path);
  process_file_type_queue = g_async_queue_new();
  process_file_type_workers = g_new(GThread *, process_file_type_num_threads);
  guint n = 0;
  for (n = 0; n < process_file_type_num_threads; n++)
  {
    process_file_type_workers[n] =
        m_thread_new("myloader_process_filetype", (GThreadFunc)process_file_type_worker, NULL, "File type worker could not be created");
  }
}

static struct filetype_item *file_type_new(gchar *filename, enum file_type file_type)
{
  struct filetype_item *fti = g_new0(struct filetype_item, 1);
  fti->filename = g_strdup(filename);
  fti->file_type = file_type;
  return fti;
}

static void file_type_free(struct filetype_item *fti)
{
  //  g_free(fti->filename); we leave this to be managed by the process_*_filename
  g_free(fti);
}

gint file_type_cmp(gconstpointer _a, gconstpointer _b, gpointer user_data)
{
  struct filetype_item *a = (struct filetype_item *)_a;
  struct filetype_item *b = (struct filetype_item *)_b;
  (void)user_data;
  gint result = (a->file_type > b->file_type) - (a->file_type < b->file_type);
  trace("comparing %s <> %s = %d", ft2str(a->file_type), ft2str(b->file_type), result);
  return result;
}

void file_type_push(enum file_type ft, gchar *filename)
{
  trace("process_file_type_queue <- %s (%s)", filename, ft2str(ft));
  if (ft != FILENAME_ENDED)
  {
    note_restore_summary_file(filename);
  }
  if (ft == LOAD_DATA)
  {
    // A .dat file is never executed: the LOAD DATA statement in its .sql file
    // reads it. It is only signalled to the loader threads waiting for it, and
    // that is done here instead of in a file-type worker. Those workers wait
    // for decompressor slots that the waiting loaders hold, so a .dat signalled
    // by them could deadlock the restore. This runs on the filename workers,
    // which never block, and the stream pushes a file only once it is complete.
    release_load_data_as_it_is_close(filename);
    return;
  }
  g_async_queue_push_sorted(process_file_type_queue, file_type_new(filename, ft), &file_type_cmp, NULL);
}

void *process_file_type_worker(void *data)
{
  (void)data;
  struct filetype_item *fti = NULL;
  while (TRUE)
  {
    fti = g_async_queue_pop(process_file_type_queue);
    trace("process_file_type_queue -> %s (%s)", fti->filename, ft2str(fti->file_type));
    switch (fti->file_type)
    {
      case METADATA_GLOBAL:
        process_metadata_global_filename(fti->filename, process_file_type_conf->context, TRUE);
        refresh_table_list(process_file_type_conf);
        break;
      case METADATA_PARTIAL:
        process_metadata_global_filename(fti->filename, process_file_type_conf->context, FALSE);
        refresh_table_list(process_file_type_conf);
        break;
      case SCHEMA_TABLESPACE:
        g_warning("Tablespace file %s has been ignored. It should be imported manually before restoring", fti->filename);
        break;
      case SCHEMA_CREATE:
      {
        gboolean target_defined = process_database_filename(fti->filename);  // pushed to database_queue
        g_atomic_int_inc(&schema_processed_counter);
        // the schema-create file is not needed when -B defines the target database
        if (target_defined)
        {
          trace("trying to remove: %s", fti->filename);
          m_remove(directory, fti->filename);
        }
        break;
      }
      case SCHEMA_SEQUENCE:
        process_schema_sequence_filename(fti->filename);  // pushed to table_queue if database is created, _database->sequence_queue otherwise
        break;
      case SCHEMA_TABLE:
        process_table_filename(fti->filename);  // pushed to table_queue if database is created, _database->table_queue otherwise
        g_atomic_int_inc(&schema_processed_counter);
        break;
      case DATA:
        if (!no_data)
        {
          if (process_data_filename(fti->filename))  // added to dbt->restore_job_list
            wake_data_threads();
        }
        else
          m_remove(directory, fti->filename);
        total_data_sql_files++;
        break;
      case LOAD_DATA:
        // file_type_push() signals .dat files and never queues them
        break;
      case SCHEMA_VIEW:
        process_schema_view_filename(fti->filename);  // pushed to view_queue
        break;
      case SCHEMA_TRIGGER:
        if (!skip_triggers)
          process_schema_post_filename(fti->filename, TRIGGER);  // pushed to post_queue
        break;
      case SCHEMA_ROUTINES:
        if (!skip_routines)
          process_schema_post_filename(fti->filename, ROUTINES);  // pushed to post_queue
        break;
      case SCHEMA_EVENTS:
        if (!skip_events)
          process_schema_post_filename(fti->filename, EVENTS);  // pushed to post_queue
        break;
      case SCHEMA_POST:
        // Legacy file with routines and events together, it can not be partially imported
        if (skip_routines != skip_events)
          g_warning("%s contains routines and events, it can not be partially imported. Use --skip-post to skip it", fti->filename);
        if (!skip_post)
          process_schema_post_filename(fti->filename, POST);  // pushed to post_queue
        break;
      case IGNORED:
        g_warning("Filename %s has been ignored", fti->filename);
        break;
      case RESUME:
        if (stream)
        {
          m_critical("We don't expect to find resume files in a stream scenario");
        }
        break;
      case FILENAME_ENDED:
        //      schema_ended();
        trace("process_file_type_queue <- %s", ft2str(fti->file_type));
        g_async_queue_push(process_file_type_queue, fti);
        return NULL;
        break;
    }
    file_type_free(fti);
    fti = NULL;
  }
  return NULL;
}

void wait_file_type_to_complete()
{
  guint n;
  trace("wait_file_type_to_complete :: Starting");
  for (n = 0; n < process_file_type_num_threads; n++)
  {
    g_thread_join(process_file_type_workers[n]);
  }
  trace("wait_file_type_to_complete :: All threads joined");
  schema_ended();
  trace("wait_file_type_to_complete :: Completed");
}

guint myloader_summary_get_files(void)
{
  return (guint)g_atomic_int_get(&amount_of_files);
}

guint64 myloader_summary_get_bytes(void)
{
  guint64 bytes = 0;

  if (restore_summary_mutex == NULL)
  {
    return 0;
  }

  g_mutex_lock(restore_summary_mutex);
  bytes = restore_summary_bytes;
  g_mutex_unlock(restore_summary_mutex);
  return bytes;
}
