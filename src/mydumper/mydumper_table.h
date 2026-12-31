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

#ifndef _src_mydumper_mydumper_table_h
#define _src_mydumper_mydumper_table_h

#include <glib.h>
#include <mysql.h>
#include <stdio.h>

#define PCRE2_CODE_UNIT_WIDTH 8
#include <pcre2.h>

#include "common.h"

#include "checksum.h"

struct database;
struct configuration;

enum db_table_states
{
  UNDEFINED,
  DEFINING,
  READY
};

struct db_table
{
  gchar              *key;
  struct database    *database;
  char               *table;
  char               *table_filename;
  char               *escaped_table;
  char               *min;
  char               *max;
  struct object_scope object_to_export;
  GString            *select_fields;
  gboolean            complete_insert;
  gboolean            dump_history;  // #932: FOR SYSTEM_TIME ALL, with ROW START and ROW END
  GString            *insert_statement;
  GString            *load_data_header;
  GString            *load_data_suffix;
  gboolean            is_transactional;
  gboolean            is_sequence;
  gboolean            is_view;
  gboolean            has_json_fields;
  gboolean            has_generated_columns;
  gboolean            has_invisible_columns;
  gboolean            skip_invisible_columns;
  // Declared type (lower-case information_schema.COLUMNS.DATA_TYPE) of the
  // columns that are not numeric, keyed by lower-case column name. Used to
  // verify the column types reported by the client library before writing
  // values unquoted (#2413), and to find the MariaDB types whose values are
  // text although the client reports them as binary (#2405).
  GHashTable *column_types;
  gint        column_types_verified;
  char       *character_set;
  guint64     rows_total;
  guint64     rows;
  guint64     estimated_remaining_steps;
  GMutex     *rows_lock;
  //  struct function_pointer ** anonymized_function;
  // The masquerade functions by column, or NULL without them. Set once in
  // new_db_table() and only read by the workers
  GHashTable                 *anonymized_function;
  gint                        anonymized_function_verified;
  gchar                      *where;
  gchar                      *limit;
  gchar                      *columns_on_insert;
  pcre2_code                 *partition_regex;
  guint                       num_threads;
  GList                      *chunks;
  GMutex                     *chunks_mutex;
  GMutex                     *write_mutex;
  GAsyncQueue                *chunks_queue;
  GList                      *primary_key;
  gchar                      *primary_key_separated_by_comma;
  gboolean                    multicolumn;
  gint                       *chunks_completed;
  struct table_level_checksum checksum;
  guint                       chunk_filesize;
  gboolean                    split_integer_tables;
  gboolean                    split_partitions;
  gboolean                    partition_per_file;
  GString                    *partition_files;
  guint64                     min_chunk_step_size;
  guint64                     starting_chunk_step_size;
  guint64                     max_chunk_step_size;
  gboolean                    is_fixed_length;
  const gchar                *data_files_order;
  guint64                     first_column_cardinality;
  gint                        next_string_part;
  enum db_table_states        status;
  guint                       max_threads_per_table;
  guint                       current_threads_running;
  gboolean                    chunks_busy;
  guint64                     string_planner_started_us;
  gint64                      string_planner_deadline_us;
  guint                       string_planner_probe_count;
  gboolean                    string_planner_budget_exhausted;
  guint64                     string_planner_estimated_rows;
};

#endif
void     initialize_table();
void     finalize_table();
guint    foreach_all_dbts(GHFunc func, gpointer user_data);
void     prefetch_table_metadata(MYSQL *conn);
void     free_db_table(struct db_table *dbt);
gboolean new_db_table(struct db_table **d, MYSQL *conn, struct configuration *conf, struct database *database, char *table, char *table_collation, gboolean is_sequence, gboolean is_view);
