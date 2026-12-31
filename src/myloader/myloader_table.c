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

#include <errno.h>
#include <glib.h>
#include <glib/gstdio.h>
#include <mysql.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>

#include "myloader/myloader.h"
#include "myloader/myloader_arguments.h"
#include "myloader/myloader_common.h"
#include "myloader/myloader_control_job.h"
#include "myloader/myloader_database.h"
#include "myloader/myloader_directory.h"
#include "myloader/myloader_global.h"
#include "myloader/myloader_process.h"
#include "myloader/myloader_restore_job.h"
#include "myloader/myloader_stream.h"
#include "myloader/myloader_worker_schema.h"

struct configuration *__conf;
extern gboolean       schema_sequence_fix;

void initialize_table(struct configuration *c)
{
  __conf = c;
}

gint compare_dbt(gconstpointer a, gconstpointer b, gpointer table_hash)
{
  gchar           *a_key = build_dbt_key(((struct db_table *)a)->database->target_database, ((struct db_table *)a)->table_filename);
  gchar           *b_key = build_dbt_key(((struct db_table *)b)->database->target_database, ((struct db_table *)b)->table_filename);
  struct db_table *a_val = g_hash_table_lookup(table_hash, a_key);
  struct db_table *b_val = g_hash_table_lookup(table_hash, b_key);
  gint             cmp = 0;
  g_free(a_key);
  g_free(b_key);
  if (a_val->rows > b_val->rows)
  {
    cmp = -1;
  }
  else if (a_val->rows < b_val->rows)
  {
    cmp = 1;
  }
  else
  {
    cmp = g_strcmp0(a_val->table_filename, b_val->table_filename);
  }
  return cmp;
}

gint compare_dbt_short(gconstpointer a, gconstpointer b)
{
  const struct db_table *dbt_a = a;
  const struct db_table *dbt_b = b;
  if (dbt_a->rows > dbt_b->rows)
  {
    return -1;
  }
  if (dbt_a->rows < dbt_b->rows)
  {
    return 1;
  }
  return g_strcmp0(dbt_a->table_filename, dbt_b->table_filename);
}

struct db_table *get_table(gchar *database_name_in_filename, gchar *table_filename)
{
  struct db_table *dbt = NULL;
  gchar           *lkey = build_dbt_key(database_name_in_filename, table_filename);
  dbt = g_hash_table_lookup(__conf->table_hash, lkey);
  return dbt;
}

// A per table setting found in the config file, otherwise default_value
static gboolean per_table_setting(const gchar *key, gchar *db_table_key, gchar *any_db_key, gchar *any_table_key, gboolean default_value)
{
  gpointer v = m_coalesce_hash(g_hash_table_lookup(conf_per_table, key), db_table_key, any_db_key, any_table_key);
  return v ? v == PER_TABLE_TRUE : default_value;
}

// Whether the section of key (not one of its wildcards) sets setting
static gboolean per_table_section_has(const gchar *setting, gchar *key)
{
  GHashTable *hash = g_hash_table_lookup(conf_per_table, setting);
  return hash != NULL && g_hash_table_lookup(hash, key) != NULL;
}

// What the deprecated object_to_import=NONE skips
static const struct skip_filter skip_all_indexes = {ELEMENT_INDEX_TYPES, NULL, TRUE, (gchar *)"1"};
static const struct skip_filter skip_all_constraints = {ELEMENT_CONSTRAINT_TYPES, NULL, TRUE, (gchar *)"1"};

gboolean append_new_db_table(struct db_table **p_dbt, struct database *_database, gchar *source_table_name, gchar *table_filename, gboolean is_view)
{
  struct db_table *dbt = NULL;
  gchar           *lkey = build_dbt_key(_database->database_name_in_filename, table_filename);
  trace("Searching for dbt with key: %s", lkey);
  //  dbt=g_hash_table_lookup(__conf->table_hash,lkey);
  gboolean r = dbt == NULL;
  if (r)
  {
    g_mutex_lock(__conf->table_hash_mutex);
    dbt = g_hash_table_lookup(__conf->table_hash, lkey);
    r = dbt == NULL;
    if (r)
    {
      trace("New dbt: %s %s %s", _database->target_database, table_filename, source_table_name);
      gchar *config_file_dbt_key = build_config_file_dbt_key(_database->source_database, table_filename);
      gchar *any_db_config_file_dbt_key = build_config_file_dbt_key("", table_filename);
      gchar *any_table_config_file_dbt_key = build_config_file_dbt_key(_database->source_database, "");
      dbt = g_new(struct db_table, 1);
      dbt->database = _database;
      dbt->create_table_name = NULL;
      dbt->table_filename = g_strdup(table_filename);
      dbt->source_table_name = g_strdup(source_table_name);
      //      dbt->rows=number_rows;
      dbt->rows = 0;
      dbt->rows_inserted = 0;
      dbt->restore_job_list = NULL;
      dbt->cmp_restore_job = NULL;          // Until the metadata says it
      dbt->restore_job_list_sorted = TRUE;  // Empty list is trivially sorted
                                            //      parse_object_scope(&(dbt->object_to_import),g_hash_table_lookup(conf_per_table.all_object_to_import, lkey));
      parse_object_scope(&(dbt->object_to_import), m_coalesce_hash(g_hash_table_lookup(conf_per_table, OBJECT_TO_IMPORT), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
      // The per table settings override the global options and the deprecated object_to_import
      struct object_scope *o = &(dbt->object_to_import);
      o->no_schema = per_table_setting(SKIP_CREATE_TABLE, config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key, o->no_schema || skip_create_table);
      o->no_view = per_table_setting(SKIP_CREATE_VIEW, config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key, o->no_view || skip_create_view);
      o->no_trigger = per_table_setting(SKIP_TRIGGERS, config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key, o->no_trigger || skip_triggers);
      // What to skip: the setting of the table, or everything with the
      // deprecated object_to_import, or the global option (#2469)
      dbt->skip_indexes = m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_INDEXES), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);
      dbt->skip_constraints = m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_CONSTRAINTS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);
      // Set in the section of the table itself: its names are checked
      dbt->skip_indexes_on_table = per_table_section_has(SKIP_INDEXES, config_file_dbt_key);
      dbt->skip_constraints_on_table = per_table_section_has(SKIP_CONSTRAINTS, config_file_dbt_key);
      if (!dbt->skip_indexes)
        dbt->skip_indexes = o->no_index ? &skip_all_indexes : &skip_indexes;
      if (!dbt->skip_constraints)
        dbt->skip_constraints = o->no_constraint ? &skip_all_constraints : &skip_constraints;
      o->no_index = SKIP_FILTER_SKIPS_ALL(dbt->skip_indexes, ELEMENT_INDEX_TYPES);
      o->no_constraint = SKIP_FILTER_SKIPS_ALL(dbt->skip_constraints, ELEMENT_CONSTRAINT_TYPES);
      o->no_data = per_table_setting(NO_DATA, config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key, o->no_data || no_data);
      dbt->engine = m_coalesce_hash(g_hash_table_lookup(conf_per_table, ENGINE), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key);

      dbt->current_threads = 0;
      dbt->max_threads = max_threads_per_table > num_threads ? num_threads : max_threads_per_table;
      dbt->retry_count = retry_count;
      dbt->mutex = g_mutex_new();
      dbt->schema_cond = g_cond_new();
      //      dbt->indexes=alter_table_statement;
      dbt->indexes = NULL;
      dbt->start_data_time = NULL;
      dbt->finish_data_time = NULL;
      dbt->start_index_time = NULL;
      dbt->finish_time = NULL;
      dbt->schema_state = NOT_FOUND;
      dbt->index_enqueued = FALSE;
      dbt->remaining_jobs = 0;
      dbt->constraints = NULL;
      dbt->count = 0;
      g_hash_table_insert(__conf->table_hash, lkey, dbt);
      trace("g_hash_table_insert(conf->table_hash, %s", lkey);
      refresh_table_list_without_table_hash_lock(__conf, FALSE);
      dbt->checksum.schema = NULL;
      dbt->checksum.trigger = NULL;
      dbt->checksum.index = NULL;
      dbt->checksum.data = NULL;

      gboolean c = FALSE;
      if (is_view)
      {
        c = GPOINTER_TO_INT(m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_VIEW_CHECKSUMS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
        // A view that is not created cannot be verified
        dbt->checksum.skip_schema = c ? c : (dbt->object_to_import.no_view || (schema_checksums ? skip_view_checksums : TRUE));
      }
      else
      {
        c = GPOINTER_TO_INT(m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_TABLE_CHECKSUMS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
        dbt->checksum.skip_schema = c ? c : (schema_checksums ? skip_table_checksums : TRUE);
      }
      c = GPOINTER_TO_INT(m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_INDEX_CHECKSUMS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
      // Indexes skipped by --skip-indexes are not created, so they cannot be verified
      dbt->checksum.skip_index = c ? c : (SKIP_FILTER_IS_SET(dbt->skip_indexes) || (schema_checksums ? skip_index_checksums : TRUE));
      c = GPOINTER_TO_INT(m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_TRIGGER_CHECKSUMS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
      dbt->checksum.skip_trigger = c ? c : (schema_checksums ? skip_trigger_checksums : TRUE);
      c = GPOINTER_TO_INT(m_coalesce_hash(g_hash_table_lookup(conf_per_table, SKIP_DATA_CHECKSUMS), config_file_dbt_key, any_db_config_file_dbt_key, any_table_config_file_dbt_key));
      dbt->checksum.skip_data = c ? c : (data_checksums ? skip_data_checksums : TRUE);

      dbt->is_view = is_view;
      dbt->checkpoint_ignore = FALSE;
      dbt->checkpoint_incomplete = FALSE;
      dbt->is_sequence = FALSE;
      dbt->in_ready_queue = FALSE;
    }
    else
    {
      if (is_view)
      {
        dbt->is_view = TRUE;
        dbt->checksum.skip_schema = dbt->object_to_import.no_view || (schema_checksums ? skip_view_checksums : TRUE);
      }
      g_free(lkey);
    }
    g_mutex_unlock(__conf->table_hash_mutex);
  }
  else
  {
    if (is_view)
      dbt->checksum.skip_schema = dbt->object_to_import.no_view || (schema_checksums ? skip_view_checksums : TRUE);
    g_free(lkey);
  }

  if (!dbt->source_table_name && source_table_name)
  {
    dbt->source_table_name = g_strdup(source_table_name);
    trace("Setting source_table_name on dbt: %s %s %s", _database->target_database, table_filename, dbt->source_table_name);
  }
  g_free(source_table_name);
  *p_dbt = dbt;
  return r;
}

void table_lock(struct db_table *dbt)
{
  trace("table_lock:: %s %s", dbt->database->target_database, dbt->source_table_name);
  g_mutex_lock(dbt->mutex);
}

void table_unlock(struct db_table *dbt)
{
  trace("table_unlock:: %s %s", dbt->database->target_database, dbt->source_table_name);
  g_mutex_unlock(dbt->mutex);
}

void free_dbt(struct db_table *dbt)
{
  g_free(dbt->table_filename);
  //  if (dbt->constraints!=NULL) g_string_free(dbt->constraints,TRUE);
  dbt->constraints = NULL;  // It should be free after constraint is executed
                            //  g_async_queue_unref(dbt->queue);
  g_cond_clear(dbt->schema_cond);
  g_mutex_clear(dbt->mutex);
}

void free_table_hash(GHashTable *table_hash)
{
  g_mutex_lock(__conf->table_hash_mutex);
  GHashTableIter iter;
  gchar         *lkey;
  if (table_hash)
  {
    g_hash_table_iter_init(&iter, table_hash);
    struct db_table *dbt = NULL;
    while (g_hash_table_iter_next(&iter, (gpointer *)&lkey, (gpointer *)&dbt))
    {
      free_dbt(dbt);
      g_free((gchar *)lkey);
      g_free(dbt);
    }
  }
  g_mutex_unlock(__conf->table_hash_mutex);
}
