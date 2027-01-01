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

#include <glib.h>
#include <glib/gstdio.h>
#include <mysql.h>
#include <mysqld_error.h>
#include <stdio.h>
#include <string.h>

#include "myloader/myloader_restore_job.h"

#include "myloader/myloader.h"
#include "myloader/myloader_checkpoint.h"
#include "myloader/myloader_common.h"
#include "myloader/myloader_control_job.h"
#include "myloader/myloader_database.h"
#include "myloader/myloader_global.h"
#include "myloader/myloader_restore.h"
#include "myloader/myloader_worker_index.h"
#include "myloader/myloader_worker_loader.h"
#include "myloader/myloader_worker_loader_main.h"
#include "signal_prompt.h"

extern int (*restore_data_from_file)(struct thread_data *, const char *, gboolean, struct database *, enum restore_job_statement_type restore_job_statement_type);

unsigned long long int total_data_sql_files = 0;
gboolean               shutdown_triggered = FALSE;
GAsyncQueue           *file_list_to_do = NULL;
static GMutex         *progress_mutex = NULL;
static GMutex         *single_threaded_create_table = NULL;
GMutex                *shutdown_triggered_mutex = NULL;
unsigned long long int progress = 0;
enum purge_mode        purge_mode = FAIL;

void initialize_restore_job()
{
  file_list_to_do = g_async_queue_new();
  single_threaded_create_table = g_mutex_new();
  progress_mutex = g_mutex_new();
  shutdown_triggered_mutex = g_mutex_new();
}

struct data_restore_job *new_data_restore_job_internal(guint index, guint64 part, guint sub_part)
{
  struct data_restore_job *drj = g_new(struct data_restore_job, 1);
  drj->index = index;
  drj->part = part;
  drj->sub_part = sub_part;
  return drj;
}

struct schema_restore_job *new_schema_restore_job_internal(struct database *database, GString *statement, enum restore_job_statement_type object)
{
  struct schema_restore_job *srj = g_new(struct schema_restore_job, 1);
  srj->database = database;
  srj->statement = statement;
  srj->object = object;
  return srj;
}

static struct restore_job *new_restore_job(char *filename, struct db_table *dbt, enum restore_job_type type)
{
  struct restore_job *rj = g_new(struct restore_job, 1);
  rj->filename = filename;
  rj->dbt = dbt;
  rj->type = type;
  return rj;
}

struct restore_job *new_data_restore_job(char *filename, enum restore_job_type type, struct db_table *dbt, guint64 part, guint sub_part)
{
  struct restore_job *rj = new_restore_job(filename, dbt, type);
  rj->data.drj = new_data_restore_job_internal(dbt->count + 1, part, sub_part);
  return rj;
}

struct restore_job *new_schema_restore_job(char *filename, enum restore_job_type type, struct db_table *dbt, struct database *database, GString *statement, enum restore_job_statement_type object)
{
  struct restore_job *srj = new_restore_job(filename, dbt, type);
  srj->data.srj = new_schema_restore_job_internal(database, statement, object);
  return srj;
}

void free_restore_job(struct restore_job *rj)
{
  // We consider that
  if (rj->filename != NULL)
    g_free(rj->filename);
  //  if ( !shutdown_triggered && rj->filename != NULL ) g_free(rj->filename);
  //  if (rj->statement != NULL ) g_string_free(rj->statement,TRUE);
  if (rj != NULL)
    g_free(rj);
}

void free_schema_restore_job(struct schema_restore_job *srj)
{
  //  g_free(srj->database);
  //  if (srj->statement!=NULL) g_string_free(srj->statement, TRUE);
  //  srj->statement=NULL;
  g_free(srj);
};

void overwrite_table_message(const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  gchar *c = g_strdup_vprintf(fmt, args);
  va_arg(args, gchar *);
  guint err = va_arg(args, guint);
  if (overwrite_unsafe || (err != ER_LOCK_WAIT_TIMEOUT && err != ER_LOCK_DEADLOCK))
  {
    g_critical("%s", c);
  }
  else
  {
    g_warning("%s", c);
  }
  g_free(c);
}

static int overwrite_table(struct thread_data *td, struct db_table *dbt)
{
  int        truncate_or_delete_failed = 0;
  GString   *data = g_string_new("");
  const char q = identifier_quote_character;
  switch (purge_mode)
  {
    case DROP:
      message("Dropping table or view (if exists) %s.%s",
          dbt->database->target_database, dbt->source_table_name);
      g_string_printf(data, "DROP TABLE IF EXISTS %c%s%c.%c%s%c",
          q, dbt->database->target_database, q, q, dbt->source_table_name, q);
      truncate_or_delete_failed = restore_data_in_gstring_extended(td, data, TRUE, dbt->database, overwrite_table_message, "Drop table %s.%s failed", dbt->database->target_database, dbt->source_table_name);
      g_string_printf(data, "DROP VIEW IF EXISTS %c%s%c.%c%s%c",
          q, dbt->database->target_database, q, q, dbt->source_table_name, q);
      if (restore_data_in_gstring(td, data, TRUE, dbt->database))
      {
        truncate_or_delete_failed = 1;
        g_critical("Drop view failed");
      }
      break;
    case TRUNCATE:
      if (dbt->constraints || dbt->indexes)
      {
        g_warning("Indexes and/or constraints were found on %s.%s which might fail during import. Use --skip-constraints and/or --skip-indexes to avoid issues. Triggers might also cause failures.", dbt->database->target_database, dbt->source_table_name);
      }
      message("Truncating table %s.%s", dbt->database->target_database, dbt->source_table_name);
      g_string_printf(data, "TRUNCATE TABLE %c%s%c.%c%s%c",
          q, dbt->database->target_database, q, q, dbt->source_table_name, q);
      truncate_or_delete_failed = restore_data_in_gstring(td, data, TRUE, dbt->database);
      if (truncate_or_delete_failed)
        g_warning("Truncate failed, we are going to try to create table or view");
      break;
    case DELETE:
      // A DELETE on an updatable view removes the rows of the table behind it
      if (is_view_in_server(td, dbt))
      {
        message("Not deleting through view %s.%s", dbt->database->target_database, dbt->source_table_name);
        break;
      }
      if (dbt->constraints || dbt->indexes)
      {
        g_warning("Indexes and/or constraints were found on %s.%s which might fail during import. Use --skip-constraints and/or --skip-indexes to avoid issues. Triggers might also cause failures.", dbt->database->target_database, dbt->source_table_name);
      }
      message("Deleting content of table %s.%s", dbt->database->target_database, dbt->source_table_name);
      g_string_printf(data, "DELETE FROM %c%s%c.%c%s%c ;\nCOMMIT",
          q, dbt->database->target_database, q, q, dbt->source_table_name, q);
      truncate_or_delete_failed = restore_data_in_gstring(td, data, TRUE, dbt->database);
      if (truncate_or_delete_failed)
        g_warning("Delete failed, we are going to try to create table or view");
      restore_data_in_gstring(td, data, TRUE, dbt->database);
      break;
    default:
      g_warning("This should not happen");
      break;
  }
  return truncate_or_delete_failed;
}

void increse_object_error(enum restore_job_statement_type object)
{
  switch (object)
  {
    case SEQUENCE:
      g_atomic_int_inc(&(detailed_errors.sequence_errors));
      break;
    case TRIGGER:
      g_atomic_int_inc(&(detailed_errors.trigger_errors));
      break;
    case TABLESPACE:
      g_atomic_int_inc(&(detailed_errors.tablespace_errors));
      break;
    case CREATE_DATABASE:
      g_atomic_int_inc(&(detailed_errors.schema_errors));
      break;
    case CREATE_TABLE:
      g_atomic_int_inc(&(detailed_errors.schema_errors));
      break;
    case VIEW:
      g_atomic_int_inc(&(detailed_errors.view_errors));
      break;
    case ROUTINES:
      g_atomic_int_inc(&(detailed_errors.routine_errors));
      break;
    case EVENTS:
      g_atomic_int_inc(&(detailed_errors.event_errors));
      break;
    case POST:
      g_atomic_int_inc(&(detailed_errors.post_errors));
      break;
    case INDEXES:
      g_atomic_int_inc(&(detailed_errors.index_errors));
      break;
    case CONSTRAINTS:
      g_atomic_int_inc(&(detailed_errors.constraints_errors));
      break;
    default:
      message("Failed object %s no place to save", rjstmtype2str(object));
  }
}

void schema_state_increment(gchar *_key, struct db_table *dbt, guint *total, enum schema_status schema_state)
{
  (void)_key;
  if (dbt->schema_state >= schema_state)
  {
    *total = *total + 1;
  }
}

void is_all_done(gchar *_key, struct db_table *dbt, guint *total)
{
  schema_state_increment(_key, dbt, total, ALL_DONE);
}

void is_created(gchar *_key, struct db_table *dbt, guint *total)
{
  schema_state_increment(_key, dbt, total, CREATED);
}

void get_total_done(struct configuration *conf, guint *total)
{
  g_mutex_lock(conf->table_hash_mutex);
  g_hash_table_foreach(conf->table_hash, (void (*)(void *, void *, void *))&is_all_done, total);
  g_mutex_unlock(conf->table_hash_mutex);
}

void get_total_created(struct configuration *conf, guint *total)
{
  g_mutex_lock(conf->table_hash_mutex);
  g_hash_table_foreach(conf->table_hash, (void (*)(void *, void *, void *))&is_created, total);
  g_mutex_unlock(conf->table_hash_mutex);
}

void execute_drop_database(struct thread_data *td, gchar *database)
{
  GString *data = g_string_new("DROP DATABASE IF EXISTS ");
  g_string_append_printf(data, "`%s`", database);
  trace("Droping database %s", database);
  if (restore_data_in_gstring_extended(td, data, TRUE, NULL, m_critical, "Failed to drop database: %s", database))
    g_atomic_int_inc(&(detailed_errors.schema_errors));
  g_string_free(data, TRUE);
}

int process_restore_job(struct thread_data *td, struct restore_job *rj)
{
  trace("Restoring %s", rj->filename);
  if (td->conf->pause_resume != NULL)
  {
    GMutex *resume_mutex = (GMutex *)g_async_queue_try_pop(td->conf->pause_resume);
    if (resume_mutex != NULL)
    {
      message("Thread %d: Stop", td->thread_id);
      g_mutex_lock(resume_mutex);
      g_mutex_unlock(resume_mutex);
      message("Thread %d: Resumming", td->thread_id);
      resume_mutex = NULL;
    }
  }
  if (shutdown_triggered)
  {
    //    message("file enqueued to allow resume: %s", rj->filename);
    g_async_queue_push(file_list_to_do, g_strdup(rj->filename));
    goto cleanup;
  }
  struct db_table *dbt = rj->dbt;
  //  guint i=0;
  guint total = 0;
  td->status = STARTED;
  switch (rj->type)
  {
    case JOB_RESTORE_STRING:
      // INDEXES
      // CONSTRAINTS
      if (!source_db || g_strcmp0(dbt->database->source_database, source_db) == 0)
      {
        gchar checkpoint_kind = rj->data.srj->object == INDEXES ? CHECKPOINT_INDEXES : CHECKPOINT_CONSTRAINTS;
        if (!no_schemas && ((rj->data.srj->object == INDEXES && !dbt->object_to_import.no_index) || (rj->data.srj->object == CONSTRAINTS && !dbt->object_to_import.no_constraint)) &&
            checkpoint_object_done(checkpoint_kind, dbt->database->target_database, dbt->source_table_name))
        {
          message("Thread %d: skipping %s of %s.%s: created by a previous run", td->thread_id,
              rjstmtype2str(rj->data.srj->object), dbt->database->target_database, dbt->source_table_name);
        }
        else if (!no_schemas && ((rj->data.srj->object == INDEXES && !dbt->object_to_import.no_index) ||
                                    (rj->data.srj->object == CONSTRAINTS && !dbt->object_to_import.no_constraint)))
        {
          get_total_done(td->conf, &total);
          if (machine_log_json)
          {
            gchar *thread_id = g_strdup_printf("%u", td->thread_id);
            gchar *tables_done = g_strdup_printf("%u", total);
            gchar *tables_total = g_strdup_printf("%u", g_hash_table_size(td->conf->table_hash));
            machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
                "MESSAGE", "restoring schema object",
                "EVENT", "restore_object_progress",
                "PHASE", "restore_schema_object",
                "STATUS", "started",
                "THREAD_ID", thread_id,
                "OBJECT", rjstmtype2str(rj->data.srj->object),
                "DB", dbt->database->target_database,
                "TABLE", dbt->source_table_name,
                "FILENAME", rj->filename,
                "TABLES_DONE", tables_done,
                "TABLES_TOTAL", tables_total,
                NULL);
            g_free(thread_id);
            g_free(tables_done);
            g_free(tables_total);
          }
          else
          {
            message("Thread %d: restoring %s %s.%s from %s. Tables %d of %d completed", td->thread_id,
                rjstmtype2str(rj->data.srj->object), dbt->database->target_database, dbt->source_table_name, rj->filename, total, g_hash_table_size(td->conf->table_hash));
          }
          gboolean object_failed = checkpoint_resuming()
                                       ? !checkpoint_resume_ddl(dbt->database->target_database, rj->data.srj->statement)
                                       : restore_data_in_gstring(td, rj->data.srj->statement, FALSE, rj->data.srj->database) != 0;
          if (object_failed)
          {
            increse_object_error(rj->data.srj->object);
            if (machine_log_json)
            {
              gchar *thread_id = g_strdup_printf("%u", td->thread_id);
              machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_CRITICAL,
                  "MESSAGE", "schema object restore failed",
                  "EVENT", "restore_object_progress",
                  "PHASE", "restore_schema_object",
                  "STATUS", "failed",
                  "THREAD_ID", thread_id,
                  "OBJECT", rjstmtype2str(rj->data.srj->object),
                  "DB", dbt->database->target_database,
                  "TABLE", dbt->source_table_name,
                  "FILENAME", rj->filename,
                  "RETRYABLE", "false",
                  "FATAL", "true",
                  NULL);
              g_free(thread_id);
            }
            message("Failed %s: %s", rjstmtype2str(rj->data.srj->object), rj->data.srj->statement->str);
          }
          else
            checkpoint_mark_object_done(checkpoint_kind, dbt->database->target_database, dbt->source_table_name);
          if (machine_log_json && !object_failed)
          {
            gchar *thread_id = g_strdup_printf("%u", td->thread_id);
            machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
                "MESSAGE", "schema object restored",
                "EVENT", "restore_object_progress",
                "PHASE", "restore_schema_object",
                "STATUS", "finished",
                "THREAD_ID", thread_id,
                "OBJECT", rjstmtype2str(rj->data.srj->object),
                "DB", dbt->database->target_database,
                "TABLE", dbt->source_table_name,
                "FILENAME", rj->filename,
                NULL);
            g_free(thread_id);
          }
        }
      }
      free_schema_restore_job(rj->data.srj);
      break;
    case JOB_TO_CREATE_TABLE:

      dbt->schema_state = CREATING;
      gboolean create_table = (!source_db || g_strcmp0(dbt->database->source_database, source_db) == 0) && !no_schemas && !dbt->object_to_import.no_schema &&
                              // The placeholder table of a view is not needed when the view is not created
                              !(dbt->is_view && dbt->object_to_import.no_view);
      gboolean created_by_previous_run = create_table && checkpoint_object_done(CHECKPOINT_TABLE, dbt->database->target_database, dbt->source_table_name);
      if (created_by_previous_run && !dbt->is_view)
      {
        enum checkpoint_table_state state = checkpoint_table_state(dbt->database->target_database, dbt->source_table_name);
        gboolean                    data_done = checkpoint_object_done(CHECKPOINT_DATA, dbt->database->target_database, dbt->source_table_name);
        if (state == CHECKPOINT_TABLE_MISSING)
        {
          message("Thread %d: table %s.%s was created by a previous run but does not exist: restoring it again", td->thread_id,
              dbt->database->target_database, dbt->source_table_name);
          created_by_previous_run = FALSE;
        }
        else if (state == CHECKPOINT_TABLE_UNSAFE && !data_done)
        {
          message("Thread %d: table %s.%s has no primary or unique key, or is not transactional, and was partially restored: restoring it again", td->thread_id,
              dbt->database->target_database, dbt->source_table_name);
          created_by_previous_run = FALSE;
        }
        else if (!data_done)
        {
          // A data file committed before the crash, but not recorded, is loaded again
          dbt->checkpoint_ignore = TRUE;
        }
      }
      else if (!create_table && checkpoint_resuming() && !dbt->is_view && !checkpoint_object_done(CHECKPOINT_DATA, dbt->database->target_database, dbt->source_table_name))
      {
        if (checkpoint_table_state(dbt->database->target_database, dbt->source_table_name) == CHECKPOINT_TABLE_SAFE)
          dbt->checkpoint_ignore = TRUE;
        else
          g_warning("Table %s.%s has no primary or unique key, or is not transactional, and it is not created by myloader: rows restored before the crash may be restored again",
              dbt->database->target_database, dbt->source_table_name);
      }
      if (created_by_previous_run)
      {
        message("Thread %d: skipping creation of table %s.%s: created by a previous run", td->thread_id,
            dbt->database->target_database, dbt->source_table_name);
      }
      else if (create_table)
      {
        if (max_threads_for_schema_creation == 1)
          g_mutex_lock(single_threaded_create_table);
        if (machine_log_json)
        {
          gchar *thread_id = g_strdup_printf("%u", td->thread_id);
          machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
              "MESSAGE", "restoring table schema",
              "EVENT", "restore_table_progress",
              "PHASE", "restore_table_schema",
              "STATUS", "started",
              "THREAD_ID", thread_id,
              "DB", dbt->database->target_database,
              "TABLE", dbt->source_table_name,
              "FILENAME", rj->filename,
              "STATE", "CREATING",
              NULL);
          g_free(thread_id);
        }
        else
        {
          message("Thread %d: restoring table %s.%s from %s", td->thread_id,
              dbt->database->target_database, dbt->source_table_name, rj->filename);
        }
        int overwrite_error = 0;
        // Created or emptied by this run: the data files recorded for it are not in it
        checkpoint_reset_table(dbt->database->target_database, dbt->source_table_name);
        // A previous run that recorded it may have created it: a table that was already there is not dropped
        gboolean created_before = checkpoint_table_creating(dbt->database->target_database, dbt->source_table_name);
        if (created_before && !overwrite_tables)
        {
          GString *drop = g_string_new("");
          g_string_printf(drop, "DROP TABLE IF EXISTS %c%s%c.%c%s%c", identifier_quote_character, dbt->database->target_database, identifier_quote_character,
              identifier_quote_character, dbt->source_table_name, identifier_quote_character);
          if (restore_data_in_gstring(td, drop, TRUE, dbt->database))
            m_critical("Drop table %s.%s failed", dbt->database->target_database, dbt->source_table_name);
          g_string_free(drop, TRUE);
        }
        if (overwrite_tables)
        {
          overwrite_error = overwrite_table(td, dbt);
          if (overwrite_error)
          {
            if (dbt->retry_count)
            {
              dbt->retry_count--;
              dbt->schema_state = NOT_CREATED;
              g_atomic_int_inc(&(detailed_errors.retries));
              m_warning("Drop table %s.%s failed: retry %u of %u", dbt->database->target_database, dbt->source_table_name, retry_count - dbt->retry_count, retry_count);
              return 1;
            }
            else
            {
              m_critical("Drop table %s.%s failed: exiting", dbt->database->target_database, dbt->source_table_name);
            }
          }
          else if (dbt->retry_count < retry_count)
          {
            m_warning("Drop table %s.%s succeeded!", dbt->database->target_database, dbt->source_table_name);
          }
        }
        if ((purge_mode == TRUNCATE || purge_mode == DELETE) && !overwrite_error)
        {
          message("Skipping table creation %s.%s from %s", dbt->database->target_database, dbt->source_table_name, rj->filename);
          checkpoint_mark_object_done(CHECKPOINT_TABLE, dbt->database->target_database, dbt->source_table_name);
        }
        else
        {
          message("Thread %d: Creating table %s.%s from content in %s. On db: %s", td->thread_id, dbt->database->target_database, dbt->source_table_name, rj->filename, dbt->database->source_database);
          if (restore_data_in_gstring(td, rj->data.srj->statement, TRUE, rj->data.srj->database))
          {
            if (machine_log_json)
            {
              gchar *thread_id = g_strdup_printf("%u", td->thread_id);
              machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_CRITICAL,
                  "MESSAGE", "table schema restore failed",
                  "EVENT", "restore_table_progress",
                  "PHASE", "restore_table_schema",
                  "STATUS", "failed",
                  "THREAD_ID", thread_id,
                  "DB", dbt->database->target_database,
                  "TABLE", dbt->source_table_name,
                  "FILENAME", rj->filename,
                  "STATE", "NOT_CREATED",
                  "RETRYABLE", "false",
                  "FATAL", purge_mode == PM_SKIP ? "false" : "true",
                  NULL);
              g_free(thread_id);
            }
            if (purge_mode == PM_SKIP)
            {
              message("Skipping table or view %s.%s",
                  dbt->database->target_database, dbt->source_table_name);
              detailed_errors.skip_errors++;
              dbt->object_to_import.no_data = TRUE;
              dbt->object_to_import.no_index = TRUE;
              dbt->object_to_import.no_constraint = TRUE;
            }
            else
            {
              g_atomic_int_inc(&(detailed_errors.schema_errors));
              if (purge_mode == FAIL)
                g_error("Thread %d: issue restoring %s", td->thread_id, rj->filename);
              else
                g_critical("Thread %d: issue restoring %s", td->thread_id, rj->filename);
            }
          }
          else
          {
            checkpoint_mark_object_done(CHECKPOINT_TABLE, dbt->database->target_database, dbt->source_table_name);
            get_total_created(td->conf, &total);
            if (machine_log_json)
            {
              gchar *thread_id = g_strdup_printf("%u", td->thread_id);
              gchar *tables_done = g_strdup_printf("%u", total);
              gchar *tables_total = g_strdup_printf("%u", g_hash_table_size(td->conf->table_hash));
              machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
                  "MESSAGE", "table schema created",
                  "EVENT", "restore_table_progress",
                  "PHASE", "restore_table_schema",
                  "STATUS", "finished",
                  "THREAD_ID", thread_id,
                  "DB", dbt->database->target_database,
                  "TABLE", dbt->source_table_name,
                  "FILENAME", rj->filename,
                  "STATE", "CREATED",
                  "TABLES_DONE", tables_done,
                  "TABLES_TOTAL", tables_total,
                  NULL);
              g_free(thread_id);
              g_free(tables_done);
              g_free(tables_total);
            }
            else
            {
              message("Thread %d: Table %s.%s created. Tables that pass created stage: %d of %d", td->thread_id, dbt->database->target_database, dbt->source_table_name, total, g_hash_table_size(td->conf->table_hash));
            }
          }
        }
        if (max_threads_for_schema_creation == 1)
          g_mutex_unlock(single_threaded_create_table);
      }
      /* Signal waiting data workers that schema is ready */
      table_lock(dbt);
      dbt->schema_state = CREATED;
      g_cond_broadcast(dbt->schema_cond);
      table_unlock(dbt);
      enqueue_table_if_ready(td->conf, dbt);
      free_schema_restore_job(rj->data.srj);
      break;
    case JOB_RESTORE_FILENAME:
      if (!source_db || g_strcmp0(dbt->database->source_database, source_db) == 0)
      {
        g_mutex_lock(progress_mutex);
        progress++;
        get_total_done(td->conf, &total);
        if (machine_log_json)
        {
          gchar *thread_id = g_strdup_printf("%u", td->thread_id);
          gchar *part_index = g_strdup_printf("%u", rj->data.drj->index);
          gchar *part_total = g_strdup_printf("%u", dbt->count);
          gchar *progress_value = g_strdup_printf("%llu", (unsigned long long)progress);
          gchar *progress_total = g_strdup_printf("%llu", (unsigned long long)total_data_sql_files);
          gchar *tables_done = g_strdup_printf("%u", total);
          gchar *tables_total = g_strdup_printf("%u", g_hash_table_size(td->conf->table_hash));
          machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
              "MESSAGE", "restoring data chunk",
              "EVENT", "restore_data_progress",
              "PHASE", "restore_data",
              "STATUS", "progress",
              "THREAD_ID", thread_id,
              "DB", dbt->database->target_database,
              "TABLE", dbt->source_table_name,
              "FILENAME", rj->filename,
              "PART_INDEX", part_index,
              "PART_TOTAL", part_total,
              "PROGRESS_VALUE", progress_value,
              "PROGRESS_TOTAL", progress_total,
              "TABLES_DONE", tables_done,
              "TABLES_TOTAL", tables_total,
              NULL);
          g_free(thread_id);
          g_free(part_index);
          g_free(part_total);
          g_free(progress_value);
          g_free(progress_total);
          g_free(tables_done);
          g_free(tables_total);
        }
        else
        {
          message("Thread %d: restoring %s.%s part %d of %d from %s | Progress %llu of %llu. Tables %d of %d completed", td->thread_id,
              dbt->database->target_database, dbt->source_table_name, rj->data.drj->index, dbt->count, rj->filename, progress, total_data_sql_files, total, g_hash_table_size(td->conf->table_hash));
        }
        g_mutex_unlock(progress_mutex);
        guint    errors_before = errors;
        gboolean recorded = FALSE;
        if (checkpoint_file_done(rj->filename))
        {
          trace("Thread %d: skipping %s: restored by a previous run", td->thread_id, rj->filename);
          recorded = TRUE;
        }
        else if (restore_data_from_file(td, rj->filename, FALSE, dbt->database, DATA_STMT) > 0)
        {
          g_atomic_int_inc(&(detailed_errors.data_errors));
          if (machine_log_json)
          {
            gchar *thread_id = g_strdup_printf("%u", td->thread_id);
            gchar *part_index = g_strdup_printf("%u", rj->data.drj->index);
            machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_CRITICAL,
                "MESSAGE", "data chunk restore failed",
                "EVENT", "restore_data_progress",
                "PHASE", "restore_data",
                "STATUS", "failed",
                "THREAD_ID", thread_id,
                "DB", dbt->database->target_database,
                "TABLE", dbt->source_table_name,
                "FILENAME", rj->filename,
                "PART_INDEX", part_index,
                "RETRYABLE", "false",
                "FATAL", "true",
                NULL);
            g_free(thread_id);
            g_free(part_index);
          }
          g_critical("Thread : issue restoring %s", rj->filename);
        }
        else if (errors == errors_before)
        {
          // A failed COMMIT only counts an error: the file must not be marked then
          checkpoint_mark_file_done(dbt->database->target_database, dbt->source_table_name, rj->filename);
          recorded = TRUE;
        }
        // Its D record would make --resume load this file again without INSERT IGNORE
        if (!recorded)
          dbt->checkpoint_incomplete = TRUE;
      }
      g_atomic_int_dec_and_test(&(dbt->remaining_jobs));
      g_free(rj->data.drj);
      break;
    case JOB_RESTORE_SCHEMA_FILENAME:
      // TABLESPACE
      // CREATE_DATABASE
      // VIEW
      // SEQUENCE
      // TRIGGER
      // ROUTINES
      // EVENTS
      // POST
      trace("Thread %d: Restoring JOB_RESTORE_SCHEMA_FILENAME %s", td->thread_id, rj->filename);
      if (!source_db || g_strcmp0(rj->data.srj->database->source_database, source_db) == 0)
      {
        if (!no_schemas && ((rj->data.srj->object == TABLESPACE) ||
                               (rj->data.srj->object == CREATE_DATABASE && !skip_create_database) ||
                               (rj->data.srj->object == VIEW && !dbt->object_to_import.no_view) ||
                               (rj->data.srj->object == SEQUENCE) ||
                               (rj->data.srj->object == TRIGGER) ||
                               (rj->data.srj->object == ROUTINES) ||
                               (rj->data.srj->object == EVENTS) ||
                               (rj->data.srj->object == POST)

                                   ))
        {
          get_total_done(td->conf, &total);
          if (machine_log_json)
          {
            gchar *thread_id = g_strdup_printf("%u", td->thread_id);
            gchar *tables_done = g_strdup_printf("%u", total);
            gchar *tables_total = g_strdup_printf("%u", g_hash_table_size(td->conf->table_hash));
            machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
                "MESSAGE", "restoring schema file",
                "EVENT", "restore_schema_file_progress",
                "PHASE", "restore_schema_file",
                "STATUS", "started",
                "THREAD_ID", thread_id,
                "OBJECT", rjstmtype2str(rj->data.srj->object),
                "DB", rj->data.srj->database->target_database,
                "FILENAME", rj->filename,
                "TABLES_DONE", tables_done,
                "TABLES_TOTAL", tables_total,
                NULL);
            g_free(thread_id);
            g_free(tables_done);
            g_free(tables_total);
          }
          else
          {
            message("Thread %d: restoring %s on `%s` from %s. Tables %d of %d completed", td->thread_id, rjstmtype2str(rj->data.srj->object),
                rj->data.srj->database->target_database, rj->filename, total, g_hash_table_size(td->conf->table_hash));
          }
          if (dbt)
            dbt->schema_state = CREATING;

          if (rj->data.srj->object == CREATE_DATABASE)
          {
            rj->data.srj->database->schema_state = CREATING;
            if (drop_database)
              execute_drop_database(td, rj->data.srj->database->target_database);
          }

          if ((rj->data.srj->statement
                      ? restore_data_in_gstring(td, rj->data.srj->statement, TRUE, rj->data.srj->object == CREATE_DATABASE ? NULL : rj->data.srj->database)
                      : restore_data_from_file(td, rj->filename, TRUE, rj->data.srj->object == CREATE_DATABASE ? NULL : rj->data.srj->database, rj->data.srj->object)) > 0)
          {
            increse_object_error(rj->data.srj->object);
            if (machine_log_json)
            {
              gchar *thread_id = g_strdup_printf("%u", td->thread_id);
              machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_CRITICAL,
                  "MESSAGE", "schema file restore failed",
                  "EVENT", "restore_schema_file_progress",
                  "PHASE", "restore_schema_file",
                  "STATUS", "failed",
                  "THREAD_ID", thread_id,
                  "OBJECT", rjstmtype2str(rj->data.srj->object),
                  "DB", rj->data.srj->database->target_database,
                  "FILENAME", rj->filename,
                  "RETRYABLE", "false",
                  "FATAL", "true",
                  NULL);
              g_free(thread_id);
            }
            if (dbt)
              dbt->schema_state = NOT_CREATED;
          }
          else if (dbt)
          {
            /* Signal waiting data workers that schema is ready */
            table_lock(dbt);
            dbt->schema_state = CREATED;
            g_cond_broadcast(dbt->schema_cond);
            table_unlock(dbt);
            enqueue_table_if_ready(td->conf, dbt);
            if (machine_log_json)
            {
              gchar *thread_id = g_strdup_printf("%u", td->thread_id);
              machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
                  "MESSAGE", "schema file restored",
                  "EVENT", "restore_schema_file_progress",
                  "PHASE", "restore_schema_file",
                  "STATUS", "finished",
                  "THREAD_ID", thread_id,
                  "OBJECT", rjstmtype2str(rj->data.srj->object),
                  "DB", rj->data.srj->database->target_database,
                  "TABLE", dbt->source_table_name,
                  "FILENAME", rj->filename,
                  NULL);
              g_free(thread_id);
            }
          }
          else if (machine_log_json)
          {
            gchar *thread_id = g_strdup_printf("%u", td->thread_id);
            machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
                "MESSAGE", "schema file restored",
                "EVENT", "restore_schema_file_progress",
                "PHASE", "restore_schema_file",
                "STATUS", "finished",
                "THREAD_ID", thread_id,
                "OBJECT", rjstmtype2str(rj->data.srj->object),
                "DB", rj->data.srj->database->target_database,
                "FILENAME", rj->filename,
                NULL);
            g_free(thread_id);
          }

          if (rj->data.srj->object == CREATE_DATABASE)
            rj->data.srj->database->schema_state = CREATED;
        }
        else if ((no_schemas || skip_create_database) && rj->data.srj->object == CREATE_DATABASE)
        {
          // In --no-schema mode, skip SQL execution but still mark database as CREATED
          // so data loading can proceed
          rj->data.srj->database->schema_state = CREATED;
        }
      }
      free_schema_restore_job(rj->data.srj);
      break;
    default:
      m_critical("Something very bad happened!");
  }
cleanup:
  (void)rj;
  //  if (rj != NULL ) free_restore_job(rj);
  td->status = COMPLETED;
  return 0;
}

/* Ctrl+c handling, see signal_prompt.h.

   shutdown_triggered_mutex is held from the moment the question is asked
   until it is answered and, on cancel, until the resume file is written, so
   stop_signal_thread() keeps waiting for both. */
static gboolean holding_shutdown_mutex = FALSE;

static void hold_shutdown_mutex()
{
  if (!holding_shutdown_mutex)
  {
    g_mutex_lock(shutdown_triggered_mutex);
    holding_shutdown_mutex = TRUE;
  }
}

static void release_shutdown_mutex()
{
  holding_shutdown_mutex = FALSE;
  g_mutex_unlock(shutdown_triggered_mutex);
}

/* The jobs left when the restore is cancelled are never run, so main() would
   wait for them forever. Like m_critical(), put the global variables back, and
   the redo log, but not the replication commands of an incomplete restore. */
static void exit_cancelled_restore()
{
  if (main_connection != NULL)
  {
    if (disable_redo_log)
      m_query_warning(main_connection, "ALTER INSTANCE ENABLE INNODB REDO_LOG", "ENABLE INNODB REDO LOG failed");
    execute_gstring(main_connection, set_global_back);
  }
  g_remove(fifo_directory);
  g_remove(load_data_tmp_directory);
  message("Shutting down gracefully completed.");
  release_shutdown_mutex();
  exit(EXIT_FAILURE);
}

static void write_resume_file()
{
  inform_restore_job_running();
  create_index_shutdown_job();
  restore_job_finish();
  gchar *filename;
  if (checkpoint)
  {
    filename = g_async_queue_pop(file_list_to_do);
    while (g_strcmp0(filename, "NO_MORE_FILES") != 0)
      filename = g_async_queue_pop(file_list_to_do);
    message("Progress kept in the checkpoint file: use --resume to continue");
    exit_cancelled_restore();
  }
  message("Writing resume.partial file");
  gchar *p = g_strdup("resume.partial"), *p2 = g_strdup("resume");

  void *outfile = g_fopen(p, "w");
  filename = g_async_queue_pop(file_list_to_do);
  while (g_strcmp0(filename, "NO_MORE_FILES") != 0)
  {
    g_debug("Adding %s to resume file", filename);
    fprintf(outfile, "%s\n", filename);
    filename = g_async_queue_pop(file_list_to_do);
  }
  fclose(outfile);
  if (g_rename(p, p2) != 0)
  {
    g_critical("Error renaming resume.partial to resume");
  }
  g_free(p);
  g_free(p2);
  exit_cancelled_restore();
}

static struct signal_prompt restore_signal_prompt = {
    .name = "restore",
    .event_prefix = "restore",
    .timestamp = FALSE,
    .shutdown_triggered = &shutdown_triggered,
    .on_prompt = hold_shutdown_mutex,
    .on_resume = release_shutdown_mutex,
    .before_cancel = hold_shutdown_mutex,
    .on_cancel = write_resume_file,
};

GMainLoop *loop = NULL;

void *signal_thread(void *data)
{
  restore_signal_prompt.pause_resume = &((struct configuration *)data)->pause_resume;
  signal_prompt_add(&restore_signal_prompt);
  loop = g_main_loop_new(NULL, TRUE);
  g_main_loop_run(loop);
  return NULL;
}

void stop_signal_thread()
{
  g_mutex_lock(shutdown_triggered_mutex);
  g_mutex_unlock(shutdown_triggered_mutex);
  if (loop)
    g_main_loop_unref(loop);
  //  g_main_loop_quit(loop);
}

void restore_job_finish()
{
  if (shutdown_triggered)
    g_async_queue_push(file_list_to_do, g_strdup("NO_MORE_FILES"));
}

gboolean process_job(struct thread_data *td, struct control_job *job, gboolean *retry)
{
  switch (job->type)
  {
    case JOB_RESTORE:
    {
      trace("Thread %d: Restoring Job", td->thread_id);
      gboolean res = process_restore_job(td, job->data.restore_job);
      if (retry)
        *retry = res;
      return TRUE;
    }
    case JOB_SHUTDOWN:  // TODO: do we need JOB_SHUTDOWN for data_queue as it is done in data_job_queue queue?
      trace("Thread %d: Shutting down", td->thread_id);
      g_free(job);
      return FALSE;
      break;
    default:
      g_free(job);
      g_critical("Something very bad happened!(1)");
      exit(EXIT_FAILURE);
  }
  g_free(job);
  return TRUE;
}
