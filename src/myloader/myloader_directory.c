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

    Authors:        David Ducos, Percona (david dot ducos at percona dot com)
*/

#include <glib.h>
#include <glib/gstdio.h>
#include <stdio.h>
#include <string.h>

#include "myloader/myloader.h"
#include "myloader/myloader_checkpoint.h"
#include "myloader/myloader_common.h"
#include "myloader/myloader_control_job.h"
#include "myloader/myloader_global.h"
#include "myloader/myloader_process.h"
#include "myloader/myloader_process_filename.h"
#include "logging.h"

GAsyncQueue *metadata_sync_queue = NULL;

void initialize_directory()
{
  metadata_sync_queue = g_async_queue_new();
  /* Main and the directory producer must both wait for metadata configuration. */
  g_async_queue_ref(metadata_sync_queue);
}

void wait_directory_to_process_metadata()
{
  g_async_queue_pop(metadata_sync_queue);
  g_async_queue_unref(metadata_sync_queue);
}

void release_directory_metadata_lock()
{
  g_async_queue_push(metadata_sync_queue, GINT_TO_POINTER(1));
  g_async_queue_push(metadata_sync_queue, GINT_TO_POINTER(1));
  if (machine_log_json_enabled())
  {
    machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
        "MESSAGE", "metadata pushed",
        "EVENT", "metadata_ready",
        "PHASE", "startup",
        "STATUS", "finished",
        NULL);
  }
  else
  {
    g_message("metadata pushed");
  }
}

void *process_directory(struct configuration *conf)
{
  (void)conf;
  GError      *error = NULL;
  const gchar *filename = NULL;
  /*
    set_db_schema_created() depends on sequences variable. It will not be
    updated until metadata is read. If DB schema is processed before metadata
    we will get wrong condition (sequences == sequences_processed == 0).
  */
  if (g_file_test("metadata", G_FILE_TEST_IS_REGULAR))
  {
    // metadata needs to be processed at the begining, that is why we are pushing into the queue
    // before reading the whole directory and excluding it after.
    process_filename_push(g_strdup("metadata"));
    wait_directory_to_process_metadata();
  }
  else
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_ERROR,
          "MESSAGE", "metadata file was not found",
          "EVENT", "metadata_ready",
          "PHASE", "startup",
          "STATUS", "failed",
          "FILENAME", "metadata",
          "FATAL", "true",
          "RETRYABLE", "false",
          NULL);
    }
    g_error("metadata file was not found");
  }
  if (resume && !checkpoint)
  {
    if (machine_log_json_enabled())
    {
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "Using resume file",
          "EVENT", "resume_file",
          "PHASE", "startup",
          "STATUS", "started",
          "FILENAME", "resume",
          NULL);
    }
    else
    {
      g_message("Using resume file");
    }
    FILE    *file = g_fopen("resume", "r");
    GString *data = g_string_sized_new(256);
    gboolean eof = FALSE;
    guint    line = 0;
    read_data(file, data, &eof, &line);
    gchar **split = NULL;
    guint   i = 0;
    while (!eof)
    {
      read_data(file, data, &eof, &line);
      split = g_strsplit(data->str, "\n", 0);
      for (i = 0; i < g_strv_length(split); i++)
      {
        if (strlen(split[i]) > 2)
        {
          filename = split[i];
          process_filename_push(filename);
        }
      }
      g_string_set_size(data, 0);
    }
    fclose(file);
  }
  else
  {
    GDir *dir = g_dir_open(directory, 0, &error);
    while ((filename = g_dir_read_name(dir)))
    {
      if (should_queue_filename(filename, conf->table_list_mutex))
        process_filename_push(filename);
    }
    g_dir_close(dir);
  }
  process_filename_queue_end();
  return NULL;
}
