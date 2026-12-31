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

#ifndef _src_myloader_myloader_table_h
#define _src_myloader_myloader_table_h

#include <glib.h>

#include "common.h"

#include "checksum.h"
#include "myloader/myloader.h"

struct database;
struct configuration;

struct db_table
{
  struct database            *database;
  gchar                      *source_table_name;
  gchar                      *table_filename;
  gchar                      *create_table_name;
  gchar                      *engine;  // engine= of the table in the configuration file
  const struct skip_filter   *skip_indexes;
  const struct skip_filter   *skip_constraints;
  gboolean                    skip_indexes_on_table;      // set in the section of the table
  gboolean                    skip_constraints_on_table;  // set in the section of the table
  struct object_scope         object_to_import;
  guint64                     rows;
  guint64                     rows_inserted;
  GList                      *restore_job_list;
  gboolean                    restore_job_list_sorted;  // Perf: lazy sorting flag
  GCompareFunc                cmp_restore_job;          // Order of restore_job_list, from the metadata
  guint                       current_threads;
  guint                       max_threads;
  guint                       retry_count;
  GMutex                     *mutex;
  GCond                      *schema_cond; /* Condition variable for schema-wait synchronization */
  GString                    *indexes;
  GString                    *constraints;
  guint                       count;
  enum schema_status          schema_state;
  gboolean                    index_enqueued;
  GDateTime                  *start_data_time;
  GDateTime                  *finish_data_time;
  GDateTime                  *start_index_time;
  GDateTime                  *finish_time;
  gint                        remaining_jobs;
  struct table_level_checksum checksum;
  gboolean                    is_view;
  gboolean                    checkpoint_ignore;      // --resume: INSERT IGNORE skips the rows restored before the crash
  gboolean                    checkpoint_incomplete;  // a data file of it was not recorded: no D record
  gboolean                    is_sequence;
  // O(1) ready queue flag: prevents duplicate enqueuing
  gboolean in_ready_queue;
};

struct db_table *get_table(gchar *database_name_in_filename, gchar *table_filename);
void             free_table_hash(GHashTable *table_hash);
gboolean         append_new_db_table(struct db_table **p_dbt, struct database *_database, gchar *source_table_name, gchar *table_filename, gboolean is_view);
gint             compare_dbt(gconstpointer a, gconstpointer b, gpointer table_hash);
gint             compare_dbt_short(gconstpointer a, gconstpointer b);
void             initialize_table(struct configuration *c);
void             table_lock(struct db_table *dbt);
void             table_unlock(struct db_table *dbt);

#endif
