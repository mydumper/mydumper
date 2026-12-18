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

#include <gio/gio.h>
#include <glib.h>
#include <glib/gerror.h>
#include <glib/gstdio.h>
#include <mysql.h>
#include <stddef.h>
#include <stdio.h>
#include <unistd.h>

#include "myloader/myloader.h"
#include "myloader/myloader_deps.h"
#include "myloader/myloader_global.h"

static void append_pmm_entry(GString *content, const gchar *_key, GAsyncQueue *queue)
{
  if (queue != NULL)
    g_string_append_printf(content, "myloader_queue{name=\"%s\"} %d\n", _key, g_async_queue_length(queue));
}

static void append_pmm_entry_tables(GString *content, struct configuration *conf)
{
  (void)content;
  GHashTableIter iter;
  gchar         *lkey;
  if (conf->table_hash)
  {
    g_hash_table_iter_init(&iter, conf->table_hash);
    struct db_table *dbt = NULL;
    while (g_hash_table_iter_next(&iter, (gpointer *)&lkey, (gpointer *)&dbt))
    {
      //      g_string_append_printf(content,"myloader_table{name=\"%s\"} %d\n",lkey,stream?(guint)g_list_length(dbt->restore_job_list):(guint)g_async_queue_length(dbt->queue));
    }
  }
}

/* Prometheus text exposition format, for the textfile collector of PMM's
   node_exporter. */
void write_myloader_pmm_entries(const gchar *filename, GString *content, void *_conf)
{
  struct configuration *conf = _conf;
  g_string_set_size(content, 0);
  g_string_append(content, "# TYPE myloader_queue gauge\n");
  append_pmm_entry(content, "database_queue", conf->database_queue);
  append_pmm_entry(content, "table_queue", conf->table_queue);
  append_pmm_entry(content, "retry_queue", conf->retry_queue);
  append_pmm_entry(content, "ready", conf->ready);
  append_pmm_entry(content, "data_queue", conf->data_queue);
  append_pmm_entry(content, "post_table_queue", conf->post_table_queue);
  append_pmm_entry(content, "post_queue", conf->post_queue);
  append_pmm_entry(content, "pause_resume", conf->pause_resume);
  //  append_pmm_entry(content,"stream_queue",      conf->stream_queue);
  append_pmm_entry_tables(content, conf);
  g_file_set_contents(filename, content->str, content->len, NULL);
}
