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

#include <gio/gio.h>
#include <math.h>

#include "mydumper/mydumper_chunks.h"

#include "mydumper/mydumper.h"
#include "mydumper/mydumper_common.h"
#include "mydumper/mydumper_create_jobs.h"
#include "mydumper/mydumper_database.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_integer_chunks.h"
#include "mydumper/mydumper_jobs.h"
#include "mydumper/mydumper_partition_chunks.h"
#include "mydumper/mydumper_start_dump.h"
#include "mydumper/mydumper_string_planner.h"
#include "mydumper/mydumper_write.h"

extern guint64  min_integer_chunk_step_size;
extern gboolean split_string_pk;
GAsyncQueue    *give_me_another_transactional_chunk_step_queue;
GAsyncQueue    *give_me_another_non_transactional_chunk_step_queue;
GThread        *chunk_builder = NULL;

GString *get_where_from_csi(struct chunk_step_item *csi)
{
  GString *where = NULL;
  switch (csi->chunk_type)
  {
    case INTEGER:
      where = g_string_new("");
      update_integer_where_on_gstring(where, FALSE, csi->prefix, csi->field, csi->chunk_step->integer_step.is_unsigned, csi->chunk_step->integer_step.type, FALSE);
      break;
    case STRING:
      where = csi->where;
      g_string_set_size(where, 0);
      update_string_where_on_gstring(
          where,
          FALSE,
          csi->prefix,
          csi->field,
          csi->chunk_step->string_step.str_min,
          csi->chunk_step->string_step.str_cur);
      break;
    default:
      break;
  }
  return where;
}

void initialize_chunk()
{
  give_me_another_transactional_chunk_step_queue = g_async_queue_new();
  give_me_another_non_transactional_chunk_step_queue = g_async_queue_new();
}

void start_chunk_builder(struct configuration *conf)
{
  if (!no_data)
  {
    chunk_builder = m_thread_new("chunk_builder", (GThreadFunc)chunk_builder_thread, conf, "Chunk builder thread could not be created");
  }
}

void finalize_chunk()
{
  g_async_queue_unref(give_me_another_transactional_chunk_step_queue);
  g_async_queue_unref(give_me_another_non_transactional_chunk_step_queue);
  if (!no_data)
  {
    g_thread_join(chunk_builder);
  }
}

void process_none_chunk(struct table_job *tj, struct chunk_step_item *csi)
{
  (void)csi;
  write_table_job_into_file(tj);
}

static void initialize_chunk_step_as_none(struct chunk_step_item *csi)
{
  csi->part = 0;
  csi->chunk_type = NONE;
  csi->chunk_functions.process = &process_none_chunk;
  csi->chunk_functions.free = NULL;
  csi->chunk_step = NULL;
}

struct chunk_step_item *new_none_chunk_step()
{
  struct chunk_step_item *csi = g_new0(struct chunk_step_item, 1);
  initialize_chunk_step_as_none(csi);
  return csi;
}

double log_base(double base, double x)
{
  return log(x) / log(base);  // Cambio de base: ln(x) / ln(base)
}

// The rows of the first chunks of a table that is split by rows: START of
// --rows, or without it, the share that the integer steps start with
static guint64 get_initial_rows_per_chunk(struct db_table *dbt, guint64 rows)
{
  guint64 rows_per_chunk = dbt->starting_chunk_step_size;
  if (rows_per_chunk == 0)
    rows_per_chunk = rows / (pow(2, dbt->max_threads_per_table) - 1);
  if (dbt->max_chunk_step_size != 0 && rows_per_chunk > dbt->max_chunk_step_size)
    rows_per_chunk = dbt->max_chunk_step_size;
  return MAX(rows_per_chunk, MAX(dbt->min_chunk_step_size, 1));
}

/* Decides, before a table with a multicolumn key is split, if a range of N
 * values of the first column is good enough to read about N rows, which is what
 * --rows asks for. It is not when each value has several rows: the chunks are
 * made by rows then, with less values of the first column, and with the next
 * column too when a single value has more rows than a chunk (#2490).
 * The values are the ones in the index statistics, as the range of the column
 * can have gaps, but never more than the ones that fit in the range. */
static gboolean has_to_be_split_by_rows(struct db_table *dbt, guint64 rows, guint64 gap_btwn_min_max)
{
  if (gap_btwn_min_max <= dbt->min_chunk_step_size)
    return TRUE;
  guint64 values = gap_btwn_min_max < G_MAXUINT64 ? gap_btwn_min_max + 1 : gap_btwn_min_max;
  guint64 cardinality = dbt->first_column_cardinality;
  // Before 11.0, InnoDB on MariaDB doubles it, to make the indexes look better
  // to the optimizer
  if (get_product() == SERVER_TYPE_MARIADB && get_major() < 11)
    cardinality /= 2;
  if (cardinality > 0 && cardinality < values)
    values = cardinality;
  trace("`%s`.`%s`: ~%" G_GUINT64_FORMAT " rows on ~%" G_GUINT64_FORMAT " values of the first column of the key", dbt->database->source_database, dbt->table, rows, values);
  // Both are estimations: up to 2 rows per value, the first column is enough
  return rows / values > 2;
}

// rows_per_chunk is not 0 when the previous column of the key is split by
// rows, and this one has to be too
struct chunk_step_item *initialize_chunk_step_item(MYSQL *conn, struct db_table *dbt, guint position, guint64 rows, guint64 rows_per_chunk, GString *prefix)
{
  if (position >= g_list_length(dbt->primary_key))
    return NULL;

  struct chunk_step_item *csi = NULL;

  gchar *field = g_list_nth_data(dbt->primary_key, position);
  gchar *query = NULL;
  /* Get minimum/maximum */
  struct M_ROW *mr = m_store_result_row(conn, query = g_strdup_printf("SELECT %s MIN(%s%s%s),MAX(%s%s%s),LEFT(MIN(%s%s%s),1),LEFT(MAX(%s%s%s),1) FROM %s%s%s.%s%s%s %s %s %s %s", is_mysql_like() ? "/*!40001 SQL_NO_CACHE */" : "", identifier_quote_character_str, field, identifier_quote_character_str, identifier_quote_character_str, field, identifier_quote_character_str, identifier_quote_character_str, field, identifier_quote_character_str, identifier_quote_character_str, field, identifier_quote_character_str, identifier_quote_character_str, dbt->database->source_database, identifier_quote_character_str, identifier_quote_character_str, dbt->table, identifier_quote_character_str, where_option || (prefix && prefix->len > 0) ? "WHERE" : "", where_option ? where_option : "", where_option && (prefix && prefix->len > 0) ? "AND" : "", prefix && prefix->len > 0 ? prefix->str : ""),
      m_message, NULL, "It is NONE with minmax == NULL", NULL);
  //  g_message("Query: %s", query);
  g_free(query);

  if (!mr->res || !mr->row)
  {
    goto cleanup;
  }

  /* Check if all values are NULL */
  if (mr->row[0] == NULL)
  {
    g_message("It is NONE with row == NULL");
    goto cleanup;
  }

  MYSQL_FIELD *fields = mysql_fetch_fields(mr->res);
  /* Support just bigger INTs for now, very dumb, no verify approach */
  guint64 unmin, unmax;
  gint64  nmin, nmax;
  gchar  *str_min, *str_max;

  switch (fields[0].type)
  {
    case MYSQL_TYPE_TINY:
    case MYSQL_TYPE_SHORT:
    case MYSQL_TYPE_LONG:
    case MYSQL_TYPE_LONGLONG:
    case MYSQL_TYPE_INT24:
      unmin = strtoull(mr->row[0], NULL, 10);
      unmax = strtoull(mr->row[1], NULL, 10);
      nmin = strtoll(mr->row[0], NULL, 10);
      nmax = strtoll(mr->row[1], NULL, 10);

      gboolean unsign = fields[0].flags & UNSIGNED_FLAG;
      guint64  gap_btwn_min_max = unsign ? unmax - unmin : signed_distance(nmin, nmax);

      if (position == 0 && dbt->multicolumn && has_to_be_split_by_rows(dbt, rows, gap_btwn_min_max))
        rows_per_chunk = get_initial_rows_per_chunk(dbt, rows);

      if (rows_per_chunk > 0)
      {
        gboolean   has_next_column = position + 1 < g_list_length(dbt->primary_key);
        union type type;
        if (unsign)
        {
          type.unsign.min = unmin;
          type.unsign.max = unmax;
        }
        else
        {
          type.sign.min = nmin;
          type.sign.max = nmax;
        }
        trace("Integer PK found on `%s`.`%s`: splitting `%s` in chunks of %" G_GUINT64_FORMAT " rows", dbt->database->source_database, dbt->table, field, rows_per_chunk);
        if (gap_btwn_min_max > 0 || has_next_column)
          csi = new_row_based_integer_step_item(prefix, field, unsign, type, rows, rows_per_chunk, dbt->min_chunk_step_size, dbt->max_chunk_step_size, position, has_next_column);
      }
      // If !(gap_btwn_min_max > min_chunk_step_size), then there is no need to split the table.
      else if (gap_btwn_min_max > dbt->min_chunk_step_size)
      {
        trace("Integer PK found on `%s`.`%s`", dbt->database->source_database, dbt->table);
        union type type;

        if (unsign)
        {
          trace("Min: %lld | Max %lld", unmin, unmax);
          type.unsign.min = unmin;
          type.unsign.max = unmax;
        }
        else
        {
          trace("Min: %lld | Max %lld", unmin, unmax);
          type.sign.min = nmin;
          type.sign.max = nmax;
        }
        guint64 _starting_chunk_step_size = dbt->starting_chunk_step_size;
        float   data_distribution = (float)rows / gap_btwn_min_max;

        double base = dbt->max_threads_per_table, argumento = gap_btwn_min_max;
        double resultado = log_base(base, argumento);

        trace("data_distribution of `%s`.`%s` %f %d %d %f %f %f %f", dbt->database->source_database, dbt->table, data_distribution, gap_btwn_min_max, rows, log2(gap_btwn_min_max), pow(gap_btwn_min_max, 1.0 / dbt->max_threads_per_table), resultado, gap_btwn_min_max / (pow(2, dbt->max_threads_per_table) - 1));
        if (dbt->starting_chunk_step_size == 0)
        {
          _starting_chunk_step_size = dbt->max_chunk_step_size != 0 ? (rows / dbt->max_threads_per_table > dbt->max_chunk_step_size ? dbt->max_chunk_step_size :
                                                                                                                                    //                                              rows/num_threads):
                                                                              gap_btwn_min_max / (pow(2, dbt->max_threads_per_table) - 1))
                                                                    :
                                                                    //                                             rows/((log(percentage_of_fragmentation )+1)*num_threads)):
                                                                    //                                               rows/num_threads;
                                          gap_btwn_min_max / (pow(2, dbt->max_threads_per_table) - 1);
          //                                             rows/((log(percentage_of_fragmentation )+1)*num_threads);

          //          if (dbt->max_chunk_step_size==0)
          max_chunk_step_size = rows / num_threads;
          //            max_chunk_step_size=gap_btwn_min_max/((log(percentage_of_fragmentation )+1)*num_threads);
        }
        else if (dbt->max_chunk_step_size != 0 && _starting_chunk_step_size > dbt->max_chunk_step_size)
          _starting_chunk_step_size = dbt->max_chunk_step_size;
        if (_starting_chunk_step_size < dbt->min_chunk_step_size)
          _starting_chunk_step_size = dbt->min_chunk_step_size;

        trace("starting_chunk_step_size: `%s`.`%s` %d", dbt->database->source_database, dbt->table, _starting_chunk_step_size);
        g_assert(_starting_chunk_step_size > 0);

        // With a fixed step, the number of a file comes from its values
        if (position == 0 && dbt->is_fixed_length)
          dbt->data_files_order = DATA_FILES_ORDER_SEQUENTIAL;

        // With a fixed step, the chunks start at multiples of the step: the
        // first one ends where the chunk of the minimum ends
        csi = new_integer_step_item(TRUE, prefix, field, unsign, type, 0, dbt->is_fixed_length, _starting_chunk_step_size, dbt->min_chunk_step_size, dbt->max_chunk_step_size, 0, FALSE, FALSE, NULL, position, dbt->multicolumn, rows);
      }
      break;
    case MYSQL_TYPE_STRING:
    case MYSQL_TYPE_VAR_STRING:
      if (rows_per_chunk > 0 || position > 0)
      {
        // Only integer columns are split by rows, and a string column is only
        // split if it is the first one: nobody would take the chunks that it
        // leaves for later (#2508)
        if (position == 1)
          dbt->multicolumn = FALSE;
      }
      else if (split_string_pk)
      {
        trace("String PK found on `%s`.`%s`", dbt->database->source_database, dbt->table);
        str_min = g_strdup(mr->row[2]);
        str_max = g_strdup(mr->row[3]);
        trace("String min: %s | max: %s | rows: %d", str_min, str_max, rows);

        guint64 _starting_chunk_step_size = dbt->starting_chunk_step_size;
        if (dbt->starting_chunk_step_size == 0)
        {
          _starting_chunk_step_size = dbt->max_chunk_step_size != 0 ? (rows / num_threads > dbt->max_chunk_step_size ? dbt->max_chunk_step_size :
                                                                                                                     //                                              rows/num_threads):
                                                                              rows / num_threads)
                                                                    :
                                                                    //                                               rows/num_threads;
                                          rows / num_threads;
        }

        csi = new_string_step_item(TRUE, prefix, field, 0, dbt->is_fixed_length, 1, str_min, str_max, _starting_chunk_step_size, 0, FALSE, FALSE, NULL, position, dbt->multicolumn, rows);
      }
      break;
    default:
      // If primary key has multiple columns and just the first column is integer, we disable the multicolumn logic
      trace("It is NONE: default");
      // Splitting by rows, the columns before this one can still be split
      if (rows_per_chunk > 0 ? position == 1 : position > 0)
        dbt->multicolumn = FALSE;
      break;
  }
cleanup:
  if (!csi && position == 0)
  {
    trace("Performing full table scan: `%s`.`%s`", dbt->database->source_database, dbt->table);
    csi = new_none_chunk_step();
  }
  m_store_result_row_free(mr);
  return csi;
}

// Only the MySQL family supports the explain_format system variable (added in
// MySQL 8.3), which can change the output of a plain EXPLAIN to TREE or JSON,
// and accepts forcing the format back with EXPLAIN FORMAT=TRADITIONAL
static gboolean explain_format_can_be_forced()
{
  switch (get_product())
  {
    case SERVER_TYPE_MYSQL:
    case SERVER_TYPE_PERCONA:
    case SERVER_TYPE_RDS:
    case SERVER_TYPE_GOOGLE:
    case SERVER_TYPE_UNKNOWN:
      return TRUE;
    default:
      return FALSE;
  }
}

guint64 get_rows_from_explain(MYSQL *conn, struct db_table *dbt, GString *where, gchar *field)
{
  const gchar  *explain_statement = "EXPLAIN";
  gchar        *query = NULL;
  struct M_ROW *mr = NULL;
  guint         row_col = 0;

execute_explain:
  query = g_strdup_printf(
      "%s SELECT %s %s%s%s FROM %s%s%s.%s%s%s%s%s",
      explain_statement,
      is_mysql_like() ? "/*!40001 SQL_NO_CACHE */" : "",
      field ? identifier_quote_character_str : "", field ? field : "*", field ? identifier_quote_character_str : "",
      identifier_quote_character_str, dbt->database->source_database, identifier_quote_character_str, identifier_quote_character_str, dbt->table, identifier_quote_character_str,
      where ? " WHERE " : "", where ? where->str : "");
  /* Get minimum/maximum */
  trace("EXPLAIN: %s", query);
  mr = m_store_result_row(conn, query,
      m_critical, m_warning, "Failed to execute EXPLAIN: %s", query);

  g_free(query);
  if (!mr->res || !mr->row)
  {
    m_store_result_row_free(mr);
    return 0;
  }

  if (!determine_explain_columns(mr->res, &row_col))
  {
    m_store_result_row_free(mr);
    // The EXPLAIN output has no rows column when explain_format is set to
    // TREE or JSON: retry once forcing the TRADITIONAL format
    if (!g_strcmp0(explain_statement, "EXPLAIN") && explain_format_can_be_forced())
    {
      explain_statement = "EXPLAIN FORMAT=TRADITIONAL";
      goto execute_explain;
    }
    g_warning("Unable to determine the estimated amount of rows of `%s`.`%s`: EXPLAIN output has no rows column", dbt->database->source_database, dbt->table);
    return 0;
  }

  if (mr->row[row_col] == NULL)
  {
    m_store_result_row_free(mr);
    return 0;
  }

  guint64 rows_in_explain = strtoull(mr->row[row_col], NULL, 10);
  m_store_result_row_free(mr);
  return rows_in_explain;
}

guint64 get_rows_from_count(MYSQL *conn, struct db_table *dbt, GString *where)
{
  char *query = NULL;

  struct M_ROW *mr = m_store_result_row(conn, query = g_strdup_printf("SELECT %s COUNT(*) FROM %s%s%s.%s%s%s%s%s", is_mysql_like() ? "/*!40001 SQL_NO_CACHE */" : "", identifier_quote_character_str, dbt->database->source_database, identifier_quote_character_str, identifier_quote_character_str, dbt->table, identifier_quote_character_str, where ? " WHERE " : "", where ? where->str : ""),
      m_critical, m_warning, "Failed to get count", NULL);
  g_free(query);
  if (!mr->res || !mr->row || mr->row[0] == NULL)
  {
    m_store_result_row_free(mr);
    return 0;
  }

  guint64 rows = strtoull(mr->row[0], NULL, 10);
  m_store_result_row_free(mr);
  return rows;
}

/* The number of the file of the new half, the one with the higher keys, when csi
 * is split by halves. Each depth has its own bit, so it is never repeated if
 * both halves go to the next depth after this. It has to be an integer
 * operation: pow() returns a double, which only has 53 bits, and two chunks
 * with the same number write on the same file. */
guint64 get_part_of_new_half(struct chunk_step_item *csi)
{
  g_assert(csi->deep <= MAX_SPLIT_DEPTH);
  return csi->part + (G_GUINT64_CONSTANT(1) << csi->deep);
}

/* The chunk builder must not wait for a lock that a worker holds while it
   queries the server: such a query can wait for a DDL statement, which waits
   for the workers that read the table, and these workers wait for the chunk
   builder, which holds the list of tables that they lock to report progress
   (issue #2420). The get_next functions skip the steps that a worker holds and
   put them back in the queue with this, which tells the chunk builder to try
   the table again later. */
void requeue_busy_chunk_step_items(struct db_table *dbt, GList *busy)
{
  for (GList *l = busy; l != NULL; l = l->next)
    g_async_queue_push(dbt->chunks_queue, l->data);
  if (busy != NULL)
    dbt->chunks_busy = TRUE;
  g_list_free(busy);
}

void set_chunk_strategy_for_dbt(MYSQL *conn, struct db_table *dbt)
{
  g_mutex_lock(dbt->chunks_mutex);
  struct chunk_step_item *csi = NULL;
  guint64                 rows;
  if (check_row_count)
  {
    rows = get_rows_from_count(conn, dbt, NULL);
  }
  else
    rows = get_rows_from_explain(conn, dbt, NULL, NULL);
  g_message("%s.%s has %s%" G_GINT64_FORMAT " rows", dbt->database->source_database, dbt->table,
      (check_row_count ? "" : "~"), rows);
  dbt->rows_total = rows;
  string_pk_planner_reset_for_table(dbt, rows);
  /* #932: a table dumped with its history is dumped in one chunk: the
   * MIN/MAX and row count queries of the chunk planners only see the current
   * rows, and FOR SYSTEM_TIME ALL can not be used with PARTITION () on a table
   * partitioned by SYSTEM_TIME. */
  GList *partitions = NULL;
  if (dbt->partition_per_file && dbt->split_partitions && !dbt->dump_history)
  {
    /* One chunk, hence one file number, per partition (issue #2245) */
    GList *chunks = new_partition_per_file_chunk_step_items(conn, dbt);
    if (chunks)
    {
      dbt->chunks = g_list_concat(chunks, dbt->chunks);
      // Numbered by the position of the partition
      dbt->data_files_order = DATA_FILES_ORDER_SEQUENTIAL;
      dbt->status = READY;
      g_mutex_unlock(dbt->chunks_mutex);
      return;
    }
  }
  /* #2451: the partitions are dumped whatever the row estimate is, as
   * --partition-regex filters which rows are dumped: only the decision to
   * split the table into chunks depends on the estimate. */
  if ((dbt->split_partitions || dbt->partition_regex) && !dbt->dump_history)
    partitions = get_partitions_for_table(conn, dbt);
  if (partitions)
  {
    csi = new_real_partition_step_item(partitions, 0, 0);
  }
  else if (rows > dbt->min_chunk_step_size && !dbt->dump_history)
  {
    if (split_string_pk && string_pk_plan_prefix_chunks(conn, dbt, rows))
    {
      // One number per prefix, in the order of the prefixes
      dbt->data_files_order = DATA_FILES_ORDER_SEQUENTIAL;
      g_mutex_unlock(dbt->chunks_mutex);
      return;
    }
    /* Tables without a usable key, including views exported as tables,
     * must be dumped as one non-splittable chunk. */
    if (dbt->split_integer_tables && dbt->primary_key)
    {
      csi = initialize_chunk_step_item(conn, dbt, 0, rows, 0, NULL);
    }
    else
    {
      csi = new_none_chunk_step();
    }
  }
  else
  {
    csi = new_none_chunk_step();
  }
  // The strings are numbered one by one, as each chunk leaves the rest to the next
  if (csi->chunk_type == STRING)
    dbt->data_files_order = DATA_FILES_ORDER_SEQUENTIAL;
  // Any other chunk is numbered by the splits: part + 2^depth
  if (csi->chunk_type != NONE && dbt->data_files_order == NULL)
    dbt->data_files_order = DATA_FILES_ORDER_BITWISE;
  //  dbt->initial_chunk_step=csi;
  dbt->chunks = g_list_prepend(dbt->chunks, csi);
  g_async_queue_push(dbt->chunks_queue, csi);
  dbt->status = READY;
  g_mutex_unlock(dbt->chunks_mutex);
}

static void get_next_dbt_and_chunk_step_item(struct db_table **dbt_pointer, struct chunk_step_item **csi, struct MList *dbt_list, gboolean *are_there_jobs_defining, gboolean *are_string_tables_processing, gboolean *max_threads_per_table_reached, gboolean *chunks_busy)
{
  GList           *iter = dbt_list->list;
  struct db_table *dbt;
  *are_there_jobs_defining = FALSE;
  *are_string_tables_processing = FALSE;
  struct chunk_step_item *lcs;

  gboolean finish = FALSE;
  guint    current_max_threads_running = 0;
  for (current_max_threads_running = 0; current_max_threads_running < max_threads_per_table && !finish; current_max_threads_running++)
  {
    //    g_message("Current current_max_threads_running: %d %d", current_max_threads_running, max_threads_per_table);

    g_mutex_lock(dbt_list->mutex);
    iter = dbt_list->list;
    //  struct chunk_step_item *(*get_next)(struct db_table *dbt);
    while (iter && !finish)
    {
      dbt = iter->data;
      // A worker holds it while it plans the chunks of the table, which
      // queries the server (see requeue_busy_chunk_step_items)
      if (!g_mutex_trylock(dbt->chunks_mutex))
      {
        *chunks_busy = TRUE;
        goto next;
      }
      //    g_message("Checking table: %s.%s", d->database->source_database, d->table);
      if (dbt->status != DEFINING)
      {
        if (dbt->status == UNDEFINED)
        {
          //        g_message("Checking table: %s.%s DEFINING NOW", d->database->source_database, d->table);
          *dbt_pointer = iter->data;
          dbt->status = DEFINING;
          *are_there_jobs_defining = TRUE;
          g_mutex_unlock(dbt->chunks_mutex);
          finish = TRUE;
          goto next;
        }

        // Set by set_chunk_strategy_for_dbt() in working_thread()
        g_assert(dbt->status == READY);

        // Initially chunks are set by set_chunk_strategy_for_dbt() and then by
        // chunk_functions.get_next(d) (see below)
        if (dbt->chunks == NULL)
        {
          g_mutex_unlock(dbt->chunks_mutex);
          goto next;
        }

        // Reading first chunk
        lcs = (struct chunk_step_item *)g_list_first(dbt->chunks)->data;
        // If it is a full table scan, we assign it and exit
        if (lcs->chunk_type == NONE)
        {
          *dbt_pointer = iter->data;
          *csi = lcs;
          dbt_list->list = g_list_remove(dbt_list->list, dbt);
          g_mutex_unlock(dbt->chunks_mutex);
          finish = TRUE;
          goto next;
        }

        // if we reach the max limit of threads per table, we continue with next table
        if (dbt->max_threads_per_table <= dbt->current_threads_running)
        {
          *max_threads_per_table_reached = TRUE;
          g_mutex_unlock(dbt->chunks_mutex);
          goto next;
        }

        if (dbt->current_threads_running > current_max_threads_running)
        {
          *max_threads_per_table_reached = TRUE;
          g_mutex_unlock(dbt->chunks_mutex);
          goto next;
        }

        dbt->chunks_busy = FALSE;
        lcs = lcs->chunk_functions.get_next(dbt);

        if (lcs != NULL)
        {
          dbt->current_threads_running++;
          *dbt_pointer = iter->data;
          *csi = lcs;
          g_mutex_unlock(dbt->chunks_mutex);
          finish = TRUE;
          goto next;
        }
        else if (dbt->chunks_busy)
        {
          // Its steps are held by workers: the table may have more chunks
          *chunks_busy = TRUE;
          g_mutex_unlock(dbt->chunks_mutex);
          goto next;
        }
        else
        {
          trace("get_next_dbt_and_chunk_step_item :: get null for %s", dbt->table);
          // If there is no more chunks on this table, we remove it from the list, and continue with the next table
          iter = iter->next;
          // Assign iter previous removing dbt from list is important as we might break the list
          dbt_list->list = g_list_remove(dbt_list->list, dbt);
          g_mutex_unlock(dbt->chunks_mutex);
          // we just continue as iter has been already set
          continue;
        }
      }
      else
      {
        g_mutex_unlock(dbt->chunks_mutex);
        *are_there_jobs_defining = TRUE;
      }
    next:
      iter = iter->next;
    }
    g_mutex_unlock(dbt_list->mutex);
  }
}

static void enqueue_shutdown_jobs(GAsyncQueue *queue, guint threads)
{
  struct job *j = NULL;
  guint       n;
  for (n = 0; n < threads; n++)
  {
    j = g_new0(struct job, 1);
    j->type = JOB_SHUTDOWN;
    g_async_queue_push(queue, j);
  }
}

static inline void enqueue_shutdown(struct table_queuing *q)
{
  enqueue_shutdown_jobs(q->queue, q->num_threads);
  enqueue_shutdown_jobs(q->defer, q->num_threads);
}

static void table_job_enqueue(struct table_queuing *q)
{
  struct db_table        *dbt;
  struct chunk_step_item *csi;
  gboolean                are_there_jobs_defining = FALSE, are_string_tables_processing = FALSE, max_threads_per_table_reached = FALSE;
  gboolean                chunks_busy = FALSE;
  g_message("Starting to enqueue %s tables", q->descr);
  for (;;)
  {
    g_async_queue_pop(q->request_chunk);
    if (shutdown_triggered)
    {
      break;
    }
    dbt = NULL;
    csi = NULL;
    max_threads_per_table_reached = FALSE;
    chunks_busy = FALSE;
    get_next_dbt_and_chunk_step_item(&dbt, &csi, q->table_list, &are_there_jobs_defining, &are_string_tables_processing, &max_threads_per_table_reached, &chunks_busy);

    if (dbt != NULL)
    {
      if (dbt->status == DEFINING)
      {
        create_job_to_determine_chunk_type(dbt, g_async_queue_push, q->queue);
        continue;
      }

      if (csi != NULL)
      {
        switch (csi->chunk_type)
        {
          case INTEGER:
            if (use_defer)
            {
              create_job_to_dump_chunk(dbt, NULL, csi->part, csi, g_async_queue_push, q->defer);
              create_job_defer(dbt, q->queue);
            }
            else
            {
              create_job_to_dump_chunk(dbt, NULL, csi->part, csi, g_async_queue_push, q->queue);
            }
            break;
          case STRING:
            create_job_to_dump_chunk(dbt, NULL, csi->part, csi, g_async_queue_push, q->queue);
            break;
          case PARTITION:
            create_job_to_dump_chunk(dbt, NULL, csi->part, csi, g_async_queue_push, q->queue);
            break;
          case NONE:
            create_job_to_dump_chunk(dbt, NULL, csi->part, csi, g_async_queue_push, q->queue);
            break;
          default:
            m_error("This should not happen %s", csi->chunk_type);
            break;
        }
      }
    }
    else
    {
      if (are_there_jobs_defining || max_threads_per_table_reached)
      {
        trace("table_job_enqueue: Are jobs defining or Max threads reached, try again later?");
        g_async_queue_push(q->request_chunk, GINT_TO_POINTER(1));
        usleep(1);
        continue;
      }
      if (chunks_busy)
      {
        trace("table_job_enqueue: Chunks held by workers, try again later");
        g_async_queue_push(q->request_chunk, GINT_TO_POINTER(1));
        g_usleep(1000);
        continue;
      }
      if (are_string_tables_processing)
      {
        g_async_queue_push(q->request_chunk, GINT_TO_POINTER(1));
        usleep(1);
        continue;
      }
      //      g_debug("chunk_builder_thread: There were not job defined");
      break;
    }
  }
  g_message("Enqueuing of %s tables completed", q->descr);
  enqueue_shutdown(q);
}

void *chunk_builder_thread(struct configuration *conf)
{
  table_job_enqueue(&conf->non_transactional);
  table_job_enqueue(&conf->transactional);
  return NULL;
}
