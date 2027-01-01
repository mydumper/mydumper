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

#ifndef _src_mydumper_mydumper_string_chunks_h
#define _src_mydumper_mydumper_string_chunks_h

#include <glib.h>

struct chunk_step_item;
struct table_job;
struct db_table;

struct string_step
{
  gboolean is_step_fixed_length;
  guint64  step;
  guint64  estimated_remaining_steps;
  guint64  rows_in_explain;
  gboolean check_max;
  gboolean check_min;
  gchar   *str_min;
  gchar   *str_prev_cur;
  gchar   *str_cur;
  gchar   *str_max;
  guint    left_length;
  GCond   *cond;
  GMutex  *cond_mutex;
  gchar   *value;  // When it is the only value of the range, to split it by the next column
};

guint                   process_string_chunk_step(struct table_job *tj, struct chunk_step_item *csi);
void                    process_string_chunk(struct table_job *tj, struct chunk_step_item *csi);
struct chunk_step_item *get_next_string_chunk(struct db_table *dbt);

struct chunk_step_item *new_string_step_item(
    gboolean include_null, GString *prefix, gchar *field, guint deep, gboolean is_step_fixed_length, guint left_length, gchar *str_min, gchar *str_max, guint64 step, guint64 part, gboolean check_min, gboolean check_max, struct chunk_step_item *next, guint position, gboolean multicolumn, guint64 rows_in_explain);

void update_string_where_on_gstring(GString *where, gboolean include_null, GString *prefix, gchar *field, gchar *str_min, gchar *str_max);
#endif
