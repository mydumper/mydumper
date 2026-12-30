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

#include "mydumper/mydumper_table.h"

#include "mydumper.h"
#include "mydumper/mydumper.h"
#include "mydumper/mydumper_chunks.h"
#include "mydumper/mydumper_common.h"
#include "mydumper/mydumper_database.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_start_dump.h"
#include "mydumper_chunks.h"
#include "mydumper_database.h"
#include "mydumper_global.h"
#include "mydumper_start_dump.h"
#include "mydumper_table.h"

// Extern
extern guint64  min_integer_chunk_step_size;
extern guint64  max_integer_chunk_step_size;
extern gboolean use_single_column;

gboolean skip_invisible_columns = FALSE;

static GMutex     *all_dbts_mutex = NULL;
static GMutex     *character_set_hash_mutex = NULL;
static GHashTable *character_set_hash = NULL;

// Bulk metadata prefetch caches (populated when --bulk-metadata-prefetch is used)
static GHashTable *json_fields_cache = NULL;       // "db.table" -> GINT_TO_POINTER(1) if has json
static GHashTable *generated_fields_cache = NULL;  // "db.table" -> GINT_TO_POINTER(1) if has generated
static GHashTable *column_types_cache = NULL;      // "db.table" -> lower-case column name -> DATA_TYPE, non-numeric columns only
static gboolean    metadata_prefetch_done = FALSE;
static gboolean    column_types_prefetched = FALSE;  // FALSE if the bulk query failed: the types are read per table

// "db.table" -> GINT_TO_POINTER(1) if has invisible columns. If its bulk query
// failed (not prefetched), they are looked for per table
static GHashTable *invisible_columns_cache = NULL;
static gboolean    invisible_columns_prefetched = FALSE;

void initialize_table()
{
  all_dbts_mutex = g_mutex_new();
  character_set_hash_mutex = g_mutex_new();
  character_set_hash = g_hash_table_new_full(g_str_hash, g_str_equal, &g_free, &g_free);
  // Initialize metadata caches (populated by prefetch_table_metadata when --bulk-metadata-prefetch)
  json_fields_cache = g_hash_table_new_full(g_str_hash, g_str_equal, &g_free, NULL);
  generated_fields_cache = g_hash_table_new_full(g_str_hash, g_str_equal, &g_free, NULL);
  invisible_columns_cache = g_hash_table_new_full(g_str_hash, g_str_equal, &g_free, NULL);
  column_types_cache = g_hash_table_new_full(g_str_hash, g_str_equal, &g_free, (GDestroyNotify)g_hash_table_unref);
}

/* Calls func on every table of all_dbts, holding the lock that new_db_table()
   takes to add one. Returns the number of tables. */
guint foreach_all_dbts(GHFunc func, gpointer user_data)
{
  g_mutex_lock(all_dbts_mutex);
  g_hash_table_foreach(all_dbts, func, user_data);
  guint n = g_hash_table_size(all_dbts);
  g_mutex_unlock(all_dbts_mutex);
  return n;
}

void finalize_table()
{
  g_hash_table_destroy(character_set_hash);
  g_mutex_free(all_dbts_mutex);
  g_mutex_free(character_set_hash_mutex);
  // Clean up metadata caches
  if (json_fields_cache)
    g_hash_table_destroy(json_fields_cache);
  if (generated_fields_cache)
    g_hash_table_destroy(generated_fields_cache);
  if (invisible_columns_cache)
    g_hash_table_destroy(invisible_columns_cache);
  if (column_types_cache)
    g_hash_table_destroy(column_types_cache);
}

// DATA_TYPE values (information_schema.COLUMNS) that mydumper may write
// without quotes. It must agree with field_is_unquoted_numeric() in
// mydumper_write.c: a column declared with any other type must never be
// written unquoted.
#define NUMERIC_DATA_TYPES "'tinyint','smallint','mediumint','int','integer','bigint','decimal','numeric','float','double','real','year'"

static GHashTable *new_column_types()
{
  // The types are interned strings: there are only a few distinct ones
  return g_hash_table_new_full(g_str_hash, g_str_equal, &g_free, NULL);
}

static void column_types_add(GHashTable *types, const gchar *column, const gchar *type)
{
  gchar *lower_type = g_ascii_strdown(type ? type : "", -1);
  g_hash_table_insert(types, g_utf8_strdown(column, -1), (gpointer)g_intern_string(lower_type));
  g_free(lower_type);
}

// Prefetch JSON, generated and invisible column metadata in bulk queries
// Called once at startup when --bulk-metadata-prefetch is used
void prefetch_table_metadata(MYSQL *conn)
{
  if (metadata_prefetch_done)
    return;

  g_message("Prefetching table metadata (collations, JSON fields, generated and invisible columns)...");
  GTimer *timer = g_timer_new();

  // Prefetch ALL collation->charset mappings in one query
  // This prevents per-table collation lookups later
  const char *collation_query =
      "SELECT COLLATION_NAME, CHARACTER_SET_NAME FROM INFORMATION_SCHEMA.COLLATIONS";
  MYSQL_RES *result = m_store_result(conn, collation_query, m_warning, "Failed to prefetch collation metadata", NULL);
  if (result)
  {
    MYSQL_ROW row;
    guint     collation_count = 0;
    g_mutex_lock(character_set_hash_mutex);
    while ((row = mysql_fetch_row(result)))
    {
      if (row[0] && row[1] && !g_hash_table_contains(character_set_hash, row[0]))
      {
        g_hash_table_insert(character_set_hash, g_strdup(row[0]), g_strdup(row[1]));
        collation_count++;
      }
    }
    g_mutex_unlock(character_set_hash_mutex);
    mysql_free_result(result);
    g_message("Prefetched %u collation->charset mappings", collation_count);
  }

  // Prefetch all tables with JSON columns - single query for ALL tables
  const char *json_query =
      "SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME FROM information_schema.COLUMNS "
      "WHERE COLUMN_TYPE = 'json'";
  result = m_store_result(conn, json_query, m_warning, "Failed to prefetch JSON column metadata", NULL);
  if (result)
  {
    MYSQL_ROW row;
    guint     json_count = 0;
    while ((row = mysql_fetch_row(result)))
    {
      gchar *cache_key = g_strdup_printf("%s.%s", row[0], row[1]);
      g_hash_table_insert(json_fields_cache, cache_key, GINT_TO_POINTER(1));
      json_count++;
    }
    mysql_free_result(result);
    g_message("Prefetched %u tables with JSON columns", json_count);
  }

  // Prefetch all tables with generated columns - single query for ALL tables
  const char *generated_query =
      "SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME FROM information_schema.COLUMNS "
      "WHERE extra LIKE '%GENERATED%' AND extra NOT LIKE '%DEFAULT_GENERATED%'";
  result = m_store_result(conn, generated_query, m_warning, "Failed to prefetch generated column metadata", NULL);
  if (result)
  {
    MYSQL_ROW row;
    guint     generated_count = 0;
    while ((row = mysql_fetch_row(result)))
    {
      gchar *cache_key = g_strdup_printf("%s.%s", row[0], row[1]);
      g_hash_table_insert(generated_fields_cache, cache_key, GINT_TO_POINTER(1));
      generated_count++;
    }
    mysql_free_result(result);
    g_message("Prefetched %u tables with generated columns", generated_count);
  }

  // Prefetch all tables with invisible columns - single query for ALL tables
  const char *invisible_query =
      "SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME FROM information_schema.COLUMNS "
      "WHERE extra LIKE '%INVISIBLE%'";
  result = m_store_result(conn, invisible_query, m_warning, "Failed to prefetch invisible column metadata", NULL);
  if (result)
  {
    MYSQL_ROW row;
    while ((row = mysql_fetch_row(result)))
      g_hash_table_insert(invisible_columns_cache, g_strdup_printf("%s.%s", row[0], row[1]), GINT_TO_POINTER(1));
    mysql_free_result(result);
    invisible_columns_prefetched = TRUE;
    g_message("Prefetched %u tables with invisible columns", g_hash_table_size(invisible_columns_cache));
  }

  // Prefetch the columns declared with a non numeric type, for every table
  const char *non_numeric_query =
      "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS "
      "WHERE LOWER(DATA_TYPE) NOT IN (" NUMERIC_DATA_TYPES ")";
  result = m_store_result(conn, non_numeric_query, m_warning, "Failed to prefetch column type metadata", NULL);
  if (result)
  {
    MYSQL_ROW row;
    while ((row = mysql_fetch_row(result)))
    {
      gchar      *cache_key = g_strdup_printf("%s.%s", row[0], row[1]);
      GHashTable *types = g_hash_table_lookup(column_types_cache, cache_key);
      if (!types)
      {
        types = new_column_types();
        g_hash_table_insert(column_types_cache, cache_key, types);
      }
      else
        g_free(cache_key);
      column_types_add(types, row[2], row[3]);
    }
    mysql_free_result(result);
    column_types_prefetched = TRUE;
  }

  metadata_prefetch_done = TRUE;
  g_message("Metadata prefetch completed in %.2f seconds", g_timer_elapsed(timer, NULL));
  g_timer_destroy(timer);
}

void free_db_table(struct db_table *dbt)
{
  g_mutex_lock(dbt->chunks_mutex);
  g_mutex_free(dbt->rows_lock);
  g_free(dbt->escaped_table);
  if (dbt->insert_statement)
    g_string_free(dbt->insert_statement, TRUE);
  if (dbt->select_fields)
    g_string_free(dbt->select_fields, TRUE);
  if (dbt->column_types)
    g_hash_table_unref(dbt->column_types);
  if (dbt->min != NULL)
    g_free(dbt->min);
  if (dbt->max != NULL)
    g_free(dbt->max);
  g_free(dbt->checksum.data);
  dbt->checksum.data = NULL;
  g_free(dbt->chunks_completed);
  if (dbt->partition_files)
    g_string_free(dbt->partition_files, TRUE);

  g_free(dbt->table);
  g_mutex_unlock(dbt->chunks_mutex);
  g_mutex_free(dbt->chunks_mutex);
  g_free(dbt);
}

static gchar *get_character_set_from_collation(MYSQL *conn, gchar *collation)
{
  g_mutex_lock(character_set_hash_mutex);
  gchar *character_set = g_hash_table_lookup(character_set_hash, collation);
  if (character_set == NULL)
  {
    gchar *query =
        g_strdup_printf(
            "SELECT CHARACTER_SET_NAME FROM INFORMATION_SCHEMA.COLLATIONS "
            "WHERE collation_name='%s'",
            collation);
    struct M_ROW *mr = m_store_result_row(conn, query, m_critical, m_warning, "Failed to get CHARACTER_SET from collation %s", collation);
    g_free(query);
    if (mr->row)
      g_hash_table_insert(character_set_hash, g_strdup(collation), character_set = g_strdup(mr->row[0]));
    m_store_result_row_free(mr);

    if (!character_set)
    {
      query =
          g_strdup_printf(
              "SELECT CHARACTER_SET_NAME FROM INFORMATION_SCHEMA.COLLATION_CHARACTER_SET_APPLICABILITY "
              "WHERE full_collation_name='%s'",
              collation);
      mr = m_store_result_row(conn, query, m_critical, m_warning, "Failed to get CHARACTER_SET from collation %s", collation);
      g_free(query);
      if (mr->row)
        g_hash_table_insert(character_set_hash, g_strdup(collation), character_set = g_strdup(mr->row[0]));
      m_store_result_row_free(mr);
    }
  }
  g_mutex_unlock(character_set_hash_mutex);
  return character_set;
}

static void get_primary_key(MYSQL *conn, struct db_table *dbt, struct configuration *conf)
{
  MYSQL_RES *indexes = NULL;
  MYSQL_ROW  row;
  dbt->primary_key = NULL;
  GPtrArray *pk_columns = g_ptr_array_new_with_free_func(g_free);
  // first have to pick index, in future should be able to preset in
  //    * configuration too
  gchar *query = g_strdup_printf("SHOW INDEX FROM %s%s%s.%s%s%s",
      identifier_quote_character_str, dbt->database->source_database, identifier_quote_character_str, identifier_quote_character_str, dbt->table, identifier_quote_character_str);
  indexes = m_store_result(conn, query, m_warning, "Failed to execute SHOW INDEX over %s", dbt->database->source_database);
  g_free(query);

  if (indexes)
  {
    while ((row = mysql_fetch_row(indexes)))
    {
      if (!strcmp(row[2], "PRIMARY"))
      {
        guint seq_in_index = row[3] ? (guint)strtoul(row[3], NULL, 10) : 0;
        if (seq_in_index == 0)
        {
          seq_in_index = 1;
        }
        while (pk_columns->len < seq_in_index)
        {
          g_ptr_array_add(pk_columns, NULL);
        }
        g_ptr_array_index(pk_columns, seq_in_index - 1) = g_strdup(row[4]);
      }
    }
    for (guint i = 0; i < pk_columns->len; i++)
    {
      gchar *field = g_ptr_array_index(pk_columns, i);
      if (field)
      {
        dbt->primary_key = g_list_append(dbt->primary_key, field);
        g_ptr_array_index(pk_columns, i) = NULL;
      }
    }
    if (dbt->primary_key)
      goto cleanup;

    // If no PK found, try using first UNIQUE index
    mysql_data_seek(indexes, 0);
    while ((row = mysql_fetch_row(indexes)))
    {
      if (!strcmp(row[1], "0"))
      {
        guint seq_in_index = row[3] ? (guint)strtoul(row[3], NULL, 10) : 0;
        if (seq_in_index == 0)
        {
          seq_in_index = 1;
        }
        while (pk_columns->len < seq_in_index)
        {
          g_ptr_array_add(pk_columns, NULL);
        }
        g_ptr_array_index(pk_columns, seq_in_index - 1) = g_strdup(row[4]);
      }
    }

    for (guint i = 0; i < pk_columns->len; i++)
    {
      gchar *field = g_ptr_array_index(pk_columns, i);
      if (field)
      {
        dbt->primary_key = g_list_append(dbt->primary_key, field);
        g_ptr_array_index(pk_columns, i) = NULL;
      }
    }

    if (dbt->primary_key)
      goto cleanup;

    // Still unlucky? Pick any high-cardinality index
    if (!dbt->primary_key && conf->use_any_index)
    {
      guint64 max_cardinality = 0;
      guint64 cardinality = 0;
      gchar  *field = NULL;
      mysql_data_seek(indexes, 0);
      while ((row = mysql_fetch_row(indexes)))
      {
        if (!strcmp(row[3], "1"))
        {
          if (row[6])
            cardinality = strtoul(row[6], NULL, 10);
          if (cardinality > max_cardinality)
          {
            field = g_strdup(row[4]);
            max_cardinality = cardinality;
          }
        }
      }
      if (field)
        dbt->primary_key = g_list_append(dbt->primary_key, field);
    }
  }

cleanup:
  if (pk_columns)
    g_ptr_array_free(pk_columns, TRUE);
  if (indexes)
    mysql_free_result(indexes);
}

static void get_primary_key_separated_by_comma(struct db_table *dbt)
{
  GString *field_list = g_string_new("");
  GList   *list = dbt->primary_key;
  gboolean first = TRUE;
  while (list)
  {
    if (first)
    {
      first = FALSE;
    }
    else
    {
      g_string_append(field_list, ",");
    }
    char  *field_name = identifier_quote_character_protect((char *)list->data);
    gchar *tb = g_strdup_printf("%s%s%s", identifier_quote_character_str, field_name, identifier_quote_character_str);
    g_free(field_name);
    g_string_append(field_list, tb);
    list = list->next;
  }
  if (field_list->len > 0)
    dbt->primary_key_separated_by_comma = g_string_free(field_list, FALSE);
}

// The columns that can be inserted: every one but the generated columns and,
// with skip_invisible, the invisible ones
static GString *get_selectable_fields(MYSQL *conn, char *database, char *table, gboolean skip_invisible)
{
  MYSQL_ROW row;

  GString *field_list = g_string_new("");

  gchar *query =
      g_strdup_printf(
          "select COLUMN_NAME from information_schema.COLUMNS "
          "where TABLE_SCHEMA='%s' and TABLE_NAME='%s' and extra "
          "not like '%%VIRTUAL GENERATED%%' and extra not like '%%STORED GENERATED%%' %s ORDER BY ORDINAL_POSITION ASC",
          database, table, skip_invisible ? "and extra not like '%INVISIBLE%'" : "");
  MYSQL_RES *res = m_store_result_critical(conn, query, "Failed to get Selectable Fields", NULL);
  g_free(query);

  gboolean first = TRUE;
  while ((row = mysql_fetch_row(res)))
  {
    if (first)
    {
      first = FALSE;
    }
    else
    {
      g_string_append(field_list, ",");
    }

    char  *field_name = identifier_quote_character_protect(row[0]);
    gchar *tb = g_strdup_printf("%s%s%s", identifier_quote_character_str, field_name, identifier_quote_character_str);
    g_free(field_name);
    g_string_append(field_list, tb);
    g_free(tb);
  }

  mysql_free_result(res);

  if (skip_invisible && field_list->len == 0)
  {
    // Every visible column is generated: without the invisible ones there is
    // nothing to select, and the rows would be lost
    g_warning("The invisible columns of %s.%s are dumped: all its other columns are generated", database, table);
    g_string_free(field_list, TRUE);
    return get_selectable_fields(conn, database, table, FALSE);
  }

  return field_list;
}

static gboolean detect_generated_fields(MYSQL *conn, gchar *database, gchar *table)
{
  gboolean result = FALSE;
  if (ignore_generated_fields)
    return FALSE;

  // Use prefetched cache if available (--bulk-metadata-prefetch)
  if (metadata_prefetch_done)
  {
    gchar *cache_key = g_strdup_printf("%s.%s", database, table);
    result = g_hash_table_contains(generated_fields_cache, cache_key);
    g_free(cache_key);
    return result;
  }

  // Fall back to per-table query
  gchar *query = g_strdup_printf(
      "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
      "WHERE TABLE_SCHEMA='%s' AND TABLE_NAME='%s' AND extra LIKE '%%GENERATED%%' AND extra NOT LIKE '%%DEFAULT_GENERATED%%' "
      "LIMIT 1",
      database, table);

  struct M_ROW *mr = m_store_result_row(conn, query, m_warning, m_message, "Failed to detect generated fields", NULL);
  g_free(query);
  result = mr->row != NULL;
  m_store_result_row_free(mr);
  return result;
}

// Sets dbt->has_json_fields, dbt->has_invisible_columns and dbt->column_types.
// Without the prefetch, or when its invisible column or column type query
// failed, they come from one query per table.
// table is the name of the table as the server returns it: dbt->table has its
// identifier quote characters doubled.
static void load_column_metadata(MYSQL *conn, struct db_table *dbt, const char *table)
{
  if (metadata_prefetch_done && invisible_columns_prefetched && column_types_prefetched)
  {
    gchar      *cache_key = g_strdup_printf("%s.%s", dbt->database->source_database, table);
    GHashTable *types = g_hash_table_lookup(column_types_cache, cache_key);
    dbt->has_json_fields = g_hash_table_contains(json_fields_cache, cache_key);
    dbt->has_invisible_columns = g_hash_table_contains(invisible_columns_cache, cache_key);
    // The map is shared with the cache: take a reference instead of
    // removing it, so the cache is only read while tables are created
    dbt->column_types = types ? g_hash_table_ref(types) : new_column_types();
    g_free(cache_key);
    return;
  }

  gchar *escaped_table = escape_string(conn, (char *)table);
  gchar *query =
      g_strdup_printf(
          "SELECT COLUMN_NAME, LOWER(COLUMN_TYPE)='json', "
          "LOWER(DATA_TYPE) IN (" NUMERIC_DATA_TYPES
          "), DATA_TYPE, extra LIKE '%%INVISIBLE%%' "
          "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='%s' AND TABLE_NAME='%s'",
          dbt->database->source_database_escaped, escaped_table);
  g_free(escaped_table);
  MYSQL_RES *res = m_store_result_critical(conn, query, "Failed to get the columns of %s.%s: %s", dbt->database->source_database, table, query);
  g_free(query);

  dbt->has_json_fields = FALSE;
  dbt->has_invisible_columns = FALSE;
  dbt->column_types = new_column_types();
  MYSQL_ROW row;
  while (res && (row = mysql_fetch_row(res)))
  {
    if (row[1] && g_strcmp0(row[1], "1") == 0)
      dbt->has_json_fields = TRUE;
    if (row[4] && g_strcmp0(row[4], "1") == 0)
      dbt->has_invisible_columns = TRUE;
    if (row[0] && g_strcmp0(row[2], "1") != 0)
      column_types_add(dbt->column_types, row[0], row[3]);
  }
  if (res)
    mysql_free_result(res);
}

static void replace_select_fields(GString *select_fields, GHashTable *column_replace_hash)
{
  if (column_replace_hash)
  {
    gchar **select_fields_list = g_strsplit(select_fields->str, ",", 0);
    g_string_set_size(select_fields, 0);
    guint  i = 0;
    gchar *val = NULL;
    for (i = 0; i < g_strv_length(select_fields_list); i++)
    {
      if (i > 0)
        g_string_append_c(select_fields, ',');
      val = g_hash_table_lookup(column_replace_hash, select_fields_list[i]);
      if (val)
        g_string_append_printf(select_fields, "%s AS %s", val, select_fields_list[i]);
      else
        g_string_append(select_fields, select_fields_list[i]);
    }
  }
}

static gchar *quote_column(const gchar *name)
{
  char  *protected_name = identifier_quote_character_protect((char *)name);
  gchar *quoted = g_strdup_printf("%s%s%s", identifier_quote_character_str, protected_name, identifier_quote_character_str);
  g_free(protected_name);
  return quoted;
}

/* #932: a MariaDB system-versioned table is dumped with its history when
 * --system-versioning-history is used: all the rows are selected with
 * FOR SYSTEM_TIME ALL and its ROW START and ROW END columns are added to the
 * column list, so that myloader can restore them with
 * system_versioning_insert_history (MariaDB 10.11+).
 * Columns declared AS ROW START / AS ROW END are listed in
 * information_schema.COLUMNS with that GENERATION_EXPRESSION; otherwise they
 * are the implicit pseudo columns ROW_START and ROW_END, which are not
 * listed. */
static void set_system_versioning_history(MYSQL *conn, struct db_table *dbt, gboolean has_columns_on_select)
{
  dbt->dump_history = FALSE;
  if (!system_versioning_history || get_product() != SERVER_TYPE_MARIADB || dbt->is_view || dbt->is_sequence)
    return;
  gchar        *query = g_strdup_printf("SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA='%s' AND TABLE_NAME='%s'",
      dbt->database->source_database_escaped, dbt->escaped_table);
  struct M_ROW *mr = m_store_result_row(conn, query, m_warning, m_message, "Failed to get the table type", NULL);
  g_free(query);
  gboolean versioned = mr->row && mr->row[0] && !g_strcmp0(mr->row[0], "SYSTEM VERSIONED");
  m_store_result_row_free(mr);
  if (!versioned)
    return;
  if (has_columns_on_select || dbt->columns_on_insert)
  {
    g_warning("%s.%s: its history is not dumped as columns_on_select or columns_on_insert is set", dbt->database->source_database, dbt->table);
    return;
  }
  gchar *row_start = NULL, *row_end = NULL;
  query = g_strdup_printf(
      "SELECT COLUMN_NAME, GENERATION_EXPRESSION FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='%s' AND TABLE_NAME='%s' "
      "AND GENERATION_EXPRESSION IN ('ROW START','ROW END')",
      dbt->database->source_database_escaped, dbt->escaped_table);
  MYSQL_RES *res = m_store_result(conn, query, m_warning, "Failed to get the ROW START and ROW END columns", NULL);
  g_free(query);
  if (res)
  {
    MYSQL_ROW row;
    while ((row = mysql_fetch_row(res)))
    {
      if (!g_strcmp0(row[1], "ROW START"))
      {
        g_free(row_start);
        row_start = quote_column(row[0]);
      }
      else
      {
        g_free(row_end);
        row_end = quote_column(row[0]);
      }
    }
    mysql_free_result(res);
  }
  if (!row_start || !row_end)
  {
    g_free(row_start);
    g_free(row_end);
    row_start = quote_column("ROW_START");
    row_end = quote_column("ROW_END");
  }
  dbt->complete_insert = TRUE;
  if (!dbt->select_fields)
    dbt->select_fields = get_selectable_fields(conn, dbt->database->source_database_escaped, dbt->escaped_table, dbt->skip_invisible_columns);
  g_string_append_printf(dbt->select_fields, ",%s,%s", row_start, row_end);
  g_free(row_start);
  g_free(row_end);
  dbt->dump_history = TRUE;
  g_message("%s.%s is system-versioned: dumping its history", dbt->database->source_database, dbt->table);
}

gboolean new_db_table(struct db_table **d, MYSQL *conn, struct configuration *conf, struct database *database, char *table, char *table_collation, gboolean is_sequence, gboolean is_view)
{
  gchar *lkey = build_dbt_key(database->source_database, table);
  g_mutex_lock(all_dbts_mutex);
  struct db_table *dbt = g_hash_table_lookup(all_dbts, lkey);
  gboolean         b;
  if (dbt)
  {
    g_free(lkey);
    b = FALSE;
    g_mutex_unlock(all_dbts_mutex);
  }
  else
  {
    gchar *config_file_dbt_key = build_config_file_dbt_key(database->source_database, table);
    gchar *any_db_config_file_dbt_key = build_config_file_dbt_key("", table);
    gchar *any_table_config_file_dbt_key = build_config_file_dbt_key(database->source_database, "");
    dbt = g_new(struct db_table, 1);
    dbt->key = lkey;
    dbt->status = UNDEFINED;
    g_hash_table_insert(all_dbts, lkey, dbt);
    g_mutex_unlock(all_dbts_mutex);
    dbt->database = database;
    dbt->table = identifier_quote_character_protect(table);
    dbt->table_filename = get_ref_table(dbt->table);
    dbt->is_sequence = is_sequence;
    dbt->is_view = is_view;
    if (table_collation == NULL)
      dbt->character_set = NULL;
    else
    {
      dbt->character_set = get_character_set_from_collation(conn, table_collation);
      if (dbt->character_set == NULL)
        g_warning("Collation '%s' not found on INFORMATION_SCHEMA.COLLATIONS used by `%s`.`%s`", table_collation, database->source_database, table);
    }
    dbt->column_types_verified = 0;
    load_column_metadata(conn, dbt, table);
    dbt->rows_lock = g_mutex_new();
    dbt->rows_total = 0;
    dbt->escaped_table = escape_string(conn, table);
    dbt->where = m_coalesce_hash(g_hash_table_lookup(conf_per_table, WHERE), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);
    dbt->limit = m_coalesce_hash(g_hash_table_lookup(conf_per_table, LIMIT), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);
    parse_object_scope(&(dbt->object_to_export), m_coalesce_hash(g_hash_table_lookup(conf_per_table, OBJECT_TO_EXPORT), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));

    dbt->partition_regex = m_coalesce_hash(g_hash_table_lookup(conf_per_table, PARTITION_REGEX), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);
    gpointer per_table_split_partitions = m_coalesce_hash(g_hash_table_lookup(conf_per_table, SPLIT_PARTITIONS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);
    gpointer per_table_partition_per_file = m_coalesce_hash(g_hash_table_lookup(conf_per_table, PARTITION_PER_FILE), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);
    dbt->partition_per_file = per_table_partition_per_file ? per_table_partition_per_file == PER_TABLE_TRUE : partition_per_file;
    dbt->partition_files = NULL;
    // --partition-per-file implies --split-partitions, unless the table section sets split-partitions
    dbt->split_partitions = per_table_split_partitions ? per_table_split_partitions == PER_TABLE_TRUE : (split_partitions || dbt->partition_per_file);
    gpointer per_table_skip_invisible_columns = m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_INVISIBLE_COLUMNS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);
    dbt->skip_invisible_columns = dbt->has_invisible_columns && (per_table_skip_invisible_columns ? per_table_skip_invisible_columns == PER_TABLE_TRUE : skip_invisible_columns);
    dbt->max_threads_per_table = max_threads_per_table;
    dbt->current_threads_running = 0;
    dbt->data_files_order = NULL;

    // Load chunk step size values
    gchar *rows_p_chunk = m_coalesce_hash(g_hash_table_lookup(conf_per_table, ROWS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);
    if (rows_p_chunk)
      dbt->split_integer_tables = parse_rows_per_chunk(rows_p_chunk, &(dbt->min_chunk_step_size), &(dbt->starting_chunk_step_size), &(dbt->max_chunk_step_size), "Invalid option on rows in configuration file");
    else
    {
      dbt->split_integer_tables = split_integer_tables;
      dbt->min_chunk_step_size = min_chunk_step_size;
      dbt->starting_chunk_step_size = starting_chunk_step_size;
      dbt->max_chunk_step_size = max_chunk_step_size;
    }
    if (dbt->min_chunk_step_size == 1 && dbt->min_chunk_step_size == dbt->starting_chunk_step_size && dbt->starting_chunk_step_size != dbt->max_chunk_step_size)
    {
      dbt->min_chunk_step_size = 2;
      dbt->starting_chunk_step_size = 2;
      g_warning("Setting min and start rows per file to 2 on %s", lkey);
    }
    dbt->is_fixed_length = dbt->min_chunk_step_size != 0 && dbt->min_chunk_step_size == dbt->starting_chunk_step_size && dbt->starting_chunk_step_size == dbt->max_chunk_step_size;
    // We are disabling the file size limit when the user set a specific --rows size
    dbt->chunk_filesize = dbt->is_fixed_length ? 0 : chunk_filesize;

    if (dbt->min_chunk_step_size == 0)
      dbt->min_chunk_step_size = MIN_CHUNK_STEP_SIZE;

    // honor --rows-hard
    if (max_integer_chunk_step_size != 0 && (dbt->max_chunk_step_size > max_integer_chunk_step_size || dbt->max_chunk_step_size == 0))
      dbt->max_chunk_step_size = max_integer_chunk_step_size;
    if (min_integer_chunk_step_size != 0 && (dbt->min_chunk_step_size < min_integer_chunk_step_size))
      dbt->min_chunk_step_size = min_integer_chunk_step_size;

    void *tmp = m_coalesce_hash(g_hash_table_lookup(conf_per_table, NUM_THREADS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);
    dbt->num_threads = tmp ? strtoul(tmp, NULL, 10) : num_threads;
    dbt->estimated_remaining_steps = 1;
    dbt->min = NULL;
    dbt->max = NULL;
    dbt->chunks = NULL;
    dbt->load_data_header = NULL;
    dbt->load_data_suffix = NULL;
    dbt->insert_statement = NULL;
    dbt->chunks_mutex = g_mutex_new();
    dbt->write_mutex = g_mutex_new();
    dbt->chunks_queue = g_async_queue_new();
    dbt->chunks_completed = g_new(int, 1);
    *(dbt->chunks_completed) = 0;
    get_primary_key(conn, dbt, conf);
    dbt->primary_key_separated_by_comma = NULL;
    if (order_by_primary_key)
      get_primary_key_separated_by_comma(dbt);
    dbt->multicolumn = !use_single_column && g_list_length(dbt->primary_key) > 1;

    gchar *columns_on_select = m_coalesce_hash(g_hash_table_lookup(conf_per_table, COLUMNS_ON_SELECT), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);

    dbt->columns_on_insert = m_coalesce_hash(g_hash_table_lookup(conf_per_table, COLUMNS_ON_INSERT), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);

    dbt->select_fields = NULL;

    GHashTable *column_replace_hash = m_coalesce_hash(g_hash_table_lookup(conf_per_table, COLUMNS_ON_SELECT_REPLACE), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);

    if (columns_on_select)
    {
      dbt->select_fields = g_string_new(columns_on_select);
      if (!dbt->columns_on_insert && complete_insert)
      {
        g_warning("Ignoring complete-insert on %s.%s due usage of columns_on_select only", dbt->database->source_database, dbt->table);
      }
    }
    else if (!dbt->columns_on_insert)
    {
      // An invisible column is neither in SELECT * nor in an INSERT without
      // column list, so its values are only dumped if the columns are named.
      // This does not depend on --no-check-generated-fields
      dbt->complete_insert = complete_insert || (dbt->has_invisible_columns && !dbt->skip_invisible_columns) || detect_generated_fields(conn, dbt->database->source_database_escaped, dbt->escaped_table);
      if (dbt->complete_insert || column_replace_hash)
      {
        //        trace("Complete insert detecting on %s", lkey);
        dbt->select_fields = get_selectable_fields(conn, dbt->database->source_database_escaped, dbt->escaped_table, dbt->skip_invisible_columns);
      }
    }

    set_system_versioning_history(conn, dbt, columns_on_select != NULL);
    replace_select_fields(dbt->select_fields, column_replace_hash);

    //    dbt->anonymized_function=get_anonymized_function_for(conn, dbt);
    dbt->anonymized_function = g_hash_table_new(g_str_hash, g_str_equal);
    dbt->checksum.index = NULL;
    dbt->checksum.data = NULL;
    dbt->checksum.schema = NULL;
    dbt->checksum.trigger = NULL;
    gboolean c = FALSE;
    if (is_view)
    {
      c = GPOINTER_TO_INT(m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_VIEW_CHECKSUMS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
      dbt->checksum.skip_schema = c ? c : (schema_checksums ? skip_view_checksums : TRUE);
    }
    else
    {
      c = GPOINTER_TO_INT(m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_TABLE_CHECKSUMS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
      dbt->checksum.skip_schema = c ? c : (schema_checksums ? skip_table_checksums : TRUE);
    }
    c = GPOINTER_TO_INT(m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_INDEX_CHECKSUMS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
    dbt->checksum.skip_index = c ? c : (schema_checksums ? skip_index_checksums : TRUE);
    c = GPOINTER_TO_INT(m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_TRIGGER_CHECKSUMS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
    dbt->checksum.skip_trigger = c ? c : (schema_checksums ? skip_trigger_checksums : TRUE);
    c = GPOINTER_TO_INT(m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_DATA_CHECKSUMS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
    dbt->checksum.skip_data = c ? c : (data_checksums ? skip_data_checksums : TRUE);
    dbt->rows = 0;
    // dbt->chunk_functions.process=NULL;
    b = TRUE;
    g_free(config_file_dbt_key);
    g_free(any_db_config_file_dbt_key);
    g_free(any_table_config_file_dbt_key);
  }
  *d = dbt;
  return b;
}
