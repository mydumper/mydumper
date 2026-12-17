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

#include "mydumper/mydumper_database.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_stream.h"
#include "mydumper/mydumper_table.h"

static void append_pmm_entry(GString *content, const gchar *metric, const gchar *_key, gint64 value)
{
  g_string_append_printf(content, "mydumper_%s{name=\"%s\"} %" G_GINT64_FORMAT "\n", metric, _key, value);
}

/* Negative when threads are waiting on an empty queue. */
static void append_pmm_entry_queue(GString *content, const gchar *_key, GAsyncQueue *queue)
{
  if (queue != NULL)
    append_pmm_entry(content, "queue", _key, g_async_queue_length(queue));
}

/* A label value: backslash, double quote and newline escaped. */
static void append_label_value(GString *content, const gchar *value)
{
  for (const gchar *c = value; *c; c++)
  {
    if (*c == '\\' || *c == '"')
      g_string_append_c(content, '\\');
    if (*c == '\n')
      g_string_append(content, "\\n");
    else
      g_string_append_c(content, *c);
  }
}

static void append_pmm_entry_table(gpointer key, gpointer value, gpointer _content)
{
  (void)key;
  struct db_table *dbt = value;
  GString         *content = _content;
  g_string_append(content, "mydumper_table{database=\"");
  append_label_value(content, dbt->database->source_database);
  g_string_append(content, "\",name=\"");
  append_label_value(content, dbt->table);
  g_string_append_printf(content, "\"} %" G_GUINT64_FORMAT "\n", dbt->estimated_remaining_steps);
}

/* Prometheus text exposition format, for the textfile collector of PMM's
   node_exporter. Called by the PMM thread, which start_dump() runs only while
   the queues and the table lists exist. */
void write_mydumper_pmm_entries(const gchar *filename, GString *content, void *_conf)
{
  struct configuration *conf = _conf;
  g_string_set_size(content, 0);
  g_string_append(content, "# TYPE mydumper_queue gauge\n");
  append_pmm_entry_queue(content, "schema_queue", conf->schema_queue);
  append_pmm_entry_queue(content, "non_transactional_queue", conf->non_transactional.queue);
  append_pmm_entry_queue(content, "non_transactional_defer_queue", conf->non_transactional.defer);
  append_pmm_entry_queue(content, "transactional_queue", conf->transactional.queue);
  append_pmm_entry_queue(content, "integer_queue", conf->transactional.defer);
  append_pmm_entry_queue(content, "post_data_queue", conf->post_data_queue);
  append_pmm_entry_queue(content, "ready", conf->ready);
  append_pmm_entry_queue(content, "unlock_tables", conf->unlock_tables);
  append_pmm_entry_queue(content, "pause_resume", conf->pause_resume);
  append_pmm_entry(content, "queue", "stream", get_stream_queue_length());
  GString *table_lines = g_string_new("# TYPE mydumper_table gauge\n");
  guint    all_tables = foreach_all_dbts(append_pmm_entry_table, table_lines);
  g_string_append(content, "# TYPE mydumper_object gauge\n");
  append_pmm_entry(content, "object", "all_tables", all_tables);
  // Use cached count for O(1) access instead of O(n) g_list_length()
  g_mutex_lock(transactional_table->mutex);
  guint trans_count = transactional_table->count;
  g_mutex_unlock(transactional_table->mutex);
  g_mutex_lock(non_transactional_table->mutex);
  guint non_trans_count = non_transactional_table->count;
  g_mutex_unlock(non_transactional_table->mutex);
  append_pmm_entry(content, "object", "transactional_tables", trans_count);
  append_pmm_entry(content, "object", "non_transactional_tables", non_trans_count);
  g_string_append_len(content, table_lines->str, table_lines->len);
  g_string_free(table_lines, TRUE);
  // Written to a temporary file and renamed: the collector never reads half a file.
  g_file_set_contents(filename, content->str, content->len, NULL);
}
