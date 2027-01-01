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
*/

#ifndef _src_mydumper_mydumper_global_h
#define _src_mydumper_mydumper_global_h

#include <errno.h>
#include <gio/gio.h>
#include <glib/gstdio.h>
#include <mysql.h>

#include "common.h"

#include "mydumper/mydumper_arguments.h"
#include "mydumper/mydumper_start_dump.h"

extern gchar       *defaults_file;
extern char        *defaults_extra_file;
extern GHashTable  *all_dbts;
extern gboolean     program_version;
extern guint        verbose;
extern gboolean     debug;
extern gchar       *tables_list;
extern const gchar *fields_enclosed_by;
extern const gchar *fields_enclosed_by_ld;
extern gchar       *lines_starting_by_ld;
extern gchar       *statement_terminated_by_ld;
extern gboolean     insert_ignore;
extern gboolean     hex_blob;
extern gboolean     skip_column_type_check;
extern gchar       *lines_terminated_by_ld;
extern gchar       *fields_terminated_by_ld;
extern gboolean     csv;
extern gboolean     clickhouse;
extern gboolean     include_header;
extern gboolean     replace;
extern guint        chunk_filesize;
extern gchar       *ignore_engines_str;
extern int          build_empty_files;
extern gboolean     exit_if_broken_table_found;
extern gboolean     no_dump_views;
extern gboolean     views_as_tables;
extern gboolean     split_partitions;
extern gboolean     partition_per_file;
extern gboolean     skip_invisible_columns;
extern guint        char_deep;
extern const gchar *exec_per_thread_extension;
extern gchar       *exec_per_thread;
extern gboolean     order_by_primary_key;
extern guint        num_exec_threads;
extern guint        snapshot_interval;
extern int          killqueries;
extern int          long_query;
extern int          long_query_retry_interval;
extern int          long_query_retries;
extern gboolean     skip_ddl_locks;
extern gboolean     skip_set_statements;
extern gboolean     use_information_schema;
extern gboolean     no_backup_locks;
extern gchar       *logfile;
// extern gboolean     help;
extern GKeyFile *key_file;
extern char    **tables;
extern int (*m_open)(char **filename, const char *);
extern char *(*identifier_quote_character_protect)(char *r);
struct db_table;
extern int (*m_close)(guint thread_id, int file, gchar *filename, guint64 size, struct db_table *dbt);
extern GAsyncQueue  *start_scheduled_dump;
extern gboolean      daemon_mode;
extern gboolean      kill_at_once;
extern gboolean      dump_events;
extern gboolean      dump_routines;
extern gboolean      dump_tablespaces;
extern gboolean      dump_triggers;
extern gboolean      ignore_generated_fields;
extern gboolean      bulk_metadata_prefetch;
extern gboolean      load_data;
extern gboolean      no_data;
extern gboolean      no_delete;
extern gboolean      no_schemas;
extern gboolean      no_stream;
extern gboolean      shutdown_triggered;
extern gboolean      skip_definer;
extern gchar        *replace_definer;
extern gboolean      skip_metadata_sorting;
extern gboolean      stream;
extern gboolean      use_fifo;
extern gboolean      use_savepoints;
extern gboolean      clear_dumpdir;
extern gboolean      dirty_dumpdir;
extern gboolean      merge_dumpdir;
extern gboolean      use_defer;
extern gboolean      check_row_count;
extern gchar        *source_db;
extern gchar        *character_set_results;
extern gchar        *disk_limits;
extern gchar        *dump_directory;
extern gchar        *exec_command;
extern gchar        *fields_escaped_by;
extern gchar        *load_data_character_set;
extern gchar        *output_directory;
extern gchar        *output_directory_str;
extern gchar        *set_names_in_conn_by_default;
extern gchar        *tidb_snapshot;
extern gchar        *where_option;
extern GHashTable   *all_where_per_table;
extern gint          database_counter;
extern struct MList *transactional_table, *non_transactional_table;
extern GMutex       *transactional_table_mutex;
extern GMutex       *non_transactional_table_mutex;
extern GList        *no_updated_tables;
extern GList        *schema_post;
extern GList        *table_schemas;
extern GList        *trigger_schemas;
extern GList        *view_schemas;
extern GRecMutex    *ready_database_dump_mutex;
extern GString      *set_global;
extern GString      *set_global_back;
extern GString      *set_session;
extern gchar        *sql_mode;
extern guint         char_chunk;
extern guint         complete_insert;
extern gboolean      system_versioning_history;
extern guint         dump_number;
extern guint         errors;
extern guint         num_threads;
extern guint64       starting_chunk_step_size;
extern guint         snapshot_count;
extern guint         statement_size;
extern guint         updated_since;
extern int           need_dummy_read;
extern int           need_dummy_toku_read;
extern int           skip_tz;
extern MYSQL        *main_connection;
extern GHashTable   *conf_per_table;
extern gboolean      schema_sequence_fix;
extern gboolean      it_is_a_consistent_backup;
extern gboolean      non_transactional_tables_unlocked;
extern gchar        *partition_regex;
extern gchar       **exec_per_thread_cmd;
extern const gchar  *compress_method;
extern guint64       min_chunk_step_size;
extern guint64       max_chunk_step_size;
extern gboolean      compact;
extern gboolean      split_integer_tables;
extern const gchar  *rows_file_extension;

// --skip-indexes and --skip-constraints (#2469)
extern struct skip_filter skip_indexes;
extern struct skip_filter skip_constraints;

extern struct replication_settings replica_data;
extern struct replication_settings source_data;

extern enum output_format         output_format;
extern struct function_pointer    identity_function_pointer;
extern GAsyncQueue               *stream_queue;
extern gboolean                   masquerade_filename;
extern enum sync_thread_lock_mode sync_thread_lock_mode;
extern guint                      trx_tables;
extern gboolean                   replica_stopped;
extern guint                      isms;

extern const gchar                    *replica_status_lock;
extern enum replica_status_consistency replica_status_consistency;

extern guint64 max_statement_size;
extern gchar  *set_names_in_conn_for_sct, *set_names_in_file_for_sct, *set_names_in_file_by_default;
extern guint   num_sequences;
enum string_pk_planner_strategy;
extern gchar                          *string_pk_planner_strategy_str;
extern gboolean                        string_pk_planner_metadata_enabled;
extern guint                           string_pk_planner_timeout_seconds;
extern guint                           string_pk_planner_max_probes;
extern guint                           string_pk_planner_max_prefixes;
extern guint64                         string_pk_planner_min_rows;
extern guint64                         string_pk_planner_target_rows_per_prefix;
extern enum string_pk_planner_strategy string_pk_planner_strategy;
#endif
