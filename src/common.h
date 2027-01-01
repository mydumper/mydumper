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

    Authors: David Ducos, Percona (david dot ducos at percona dot com)
*/

#ifndef _src_common_h
#define _src_common_h

#include <glib.h>
#include <mysql.h>
#include <stdio.h>

#include "common_options.h"

#define MYLOADER_MODE "myloader_mode"
#define IS_TRX_TABLE 2
#define INCLUDE_CONSTRAINT 4
#define IS_ALTER_TABLE_PRESENT 8

// The element types of a CREATE TABLE (#2469)
#define ELEMENT_PRIMARY (1 << 0)
#define ELEMENT_UNIQUE (1 << 1)
#define ELEMENT_SECONDARY (1 << 2)
#define ELEMENT_FULLTEXT (1 << 3)
#define ELEMENT_SPATIAL (1 << 4)
#define ELEMENT_FOREIGN (1 << 5)
#define ELEMENT_CHECK (1 << 6)
// The ones --skip-indexes and --skip-constraints can skip
#define ELEMENT_INDEX_TYPES (ELEMENT_UNIQUE | ELEMENT_SECONDARY | ELEMENT_FULLTEXT | ELEMENT_SPATIAL)
#define ELEMENT_CONSTRAINT_TYPES (ELEMENT_FOREIGN | ELEMENT_CHECK)

// The value of --skip-indexes or --skip-constraints (#2469): the element types
// and the names (unquoted) that are skipped. all is set by no value, 1 or true:
// every type, as before #2469.
struct skip_filter
{
  guint    types;
  GList   *names;
  gboolean all;
  gchar   *value;
};
// Whether the filter skips something, and every type of family. Functions:
// as macros, old gcc rejects their NULL check on &filter (-Werror=address)
static inline gboolean SKIP_FILTER_IS_SET(const struct skip_filter *f)
{
  return f != NULL && (f->types != 0 || f->names != NULL);
}
static inline gboolean SKIP_FILTER_SKIPS_ALL(const struct skip_filter *f, guint family)
{
  return f != NULL && (f->types & family) == family;
}
#define START_SLAVE "START SLAVE"
#define START_SLAVE_SQL_THREAD "START SLAVE SQL_THREAD"
#define CALL_START_REPLICATION "CALL mysql.rds_start_replication()"
#define STOP_SLAVE_SQL_THREAD "STOP SLAVE SQL_THREAD"
#define STOP_SLAVE "STOP SLAVE"
#define CALL_STOP_REPLICATION "CALL mysql.rds_stop_replication()"
#define RESET_SLAVE "RESET SLAVE"
#define CALL_RESET_EXTERNAL_MASTER "CALL mysql.rds_reset_external_master()"
#define SHOW_SLAVE_STATUS "SHOW SLAVE STATUS"
#define SHOW_ALL_SLAVES_STATUS "SHOW ALL SLAVES STATUS"
#define START_REPLICA "START REPLICA"
#define START_REPLICA_SQL_THREAD "START REPLICA SQL_THREAD"
#define STOP_REPLICA "STOP REPLICA"
#define STOP_REPLICA_SQL_THREAD "STOP REPLICA SQL_THREAD"
#define RESET_REPLICA "RESET REPLICA"
#define SHOW_REPLICA_STATUS "SHOW REPLICA STATUS"
#define SHOW_ALL_REPLICAS_STATUS "SHOW ALL REPLICAS STATUS"
#define SHOW_MASTER_STATUS "SHOW MASTER STATUS"
#define SHOW_BINLOG_STATUS "SHOW BINLOG STATUS"
#define SHOW_BINARY_LOG_STATUS "SHOW BINARY LOG STATUS"
#define CHANGE_MASTER "CHANGE MASTER"
#define CHANGE_REPLICATION_SOURCE "CHANGE REPLICATION SOURCE"
#define FLUSH_TABLES_WITH_READ_LOCK "FLUSH TABLES WITH READ LOCK"
#define FLUSH_NO_WRITE_TO_BINLOG_TABLES "FLUSH NO_WRITE_TO_BINLOG TABLES"
#define GZIP "gzip"
#define ZSTD "zstd"
#define ZSTD_EXTENSION ".zst"
#define GZIP_EXTENSION ".gz"
#define EMPTY_STRING ""
#define CAST "CAST("
#define AS_BINARY "AS BINARY)"
#define BINARY_CHARSET "binary"
#define AUTO_CHARSET "auto"
#define ANONYMIZED_FUNCTION "anonymized_function"
#define OBJECT_TO_EXPORT "object_to_export"
#define OBJECT_TO_IMPORT "object_to_import"
#define LIMIT "limit"
#define WHERE "where"
#define ROWS "rows"
// Key of the tables in the metadata file, and its values: how mydumper has
// numbered the data files, so myloader takes them in the order of the keys
#define DATA_FILES_ORDER "data_files_order"
#define DATA_FILES_ORDER_BITWISE "BITWISE"
#define DATA_FILES_ORDER_SEQUENTIAL "SEQUENTIAL"
#define ENGINE "engine"
#define NUM_THREADS "num_threads"
#define COLUMNS_ON_SELECT "columns_on_select"
#define COLUMNS_ON_SELECT_REPLACE "columns_on_select_replace"
#define COLUMNS_ON_INSERT "columns_on_insert"
#define PARTITION_REGEX "partition_regex"
#define STATEMENT_BUFFER_INITIAL_SIZE 1000000

#define SKIP_INDEX_CHECKSUMS "skip-index-checksums"
#define SKIP_TABLE_CHECKSUMS "skip-table-checksums"
#define SKIP_VIEW_CHECKSUMS "skip-view-checksums"
#define SKIP_TRIGGER_CHECKSUMS "skip-trigger-checksums"
#define SKIP_DATA_CHECKSUMS "skip-data-checksums"
#define SKIP_DATABASE_CHECKSUMS "skip-database-checksums"
#define SKIP_ROUTINE_CHECKSUMS "skip-routine-checksums"
#define SKIP_EVENT_CHECKSUMS "skip-event-checksums"

// Per table boolean settings, stored as PER_TABLE_TRUE or PER_TABLE_FALSE
// to tell a setting that is FALSE from one that is not set
#define SKIP_CREATE_TABLE "skip-create-table"
#define SKIP_CREATE_VIEW "skip-create-view"
#define SKIP_TRIGGERS "skip-triggers"
// Per table settings stored as a struct skip_filter
#define SKIP_INDEXES "skip-indexes"
#define SKIP_CONSTRAINTS "skip-constraints"
#define NO_DATA "no-data"
#define SPLIT_PARTITIONS "split-partitions"
#define PARTITION_PER_FILE "partition-per-file"
#define SKIP_INVISIBLE_COLUMNS "skip-invisible-columns"
#define PER_TABLE_FALSE GINT_TO_POINTER(1)
#define PER_TABLE_TRUE GINT_TO_POINTER(2)

extern GList                      *ignore_errors_list;
extern GHashTable                 *ignore_errors_set;
extern gboolean                    ignore_all_errors;
extern const gchar                *start_replica;
extern const gchar                *stop_replica;
extern const gchar                *start_replica_sql_thread;
extern const gchar                *stop_replica_sql_thread;
extern const gchar                *reset_replica;
extern const gchar                *show_replica_status;
extern const gchar                *show_all_replicas_status;
extern const gchar                *show_binary_log_status;
extern const gchar                *change_replication_source;
extern enum source_control_command source_control_command;
extern guint                       throttle_max_usleep_limit;
void                               initialize_zstd_cmd();
void                               initialize_gzip_cmd();

struct object_scope
{
  gboolean no_data;
  gboolean no_schema;
  gboolean no_view;
  gboolean no_trigger;
  gboolean no_index;
  gboolean no_constraint;
};

struct M_ROW
{
  MYSQL_RES *res;
  MYSQL_ROW  row;
};

#define STREAM_BUFFER_SIZE 1000000
#define STREAM_BUFFER_SIZE_NO_STREAM 100
struct function_pointer;
typedef gboolean (*fun_ptr)(GString *, gchar *, gulong *, struct function_pointer *);

struct function_pointer
{
  // use when writing
  fun_ptr  function;
  gboolean is_pre;

  // Content after `column`=
  gchar *value;

  // Used inside the function
  GList      *parse;
  GList      *delimiters;
  GHashTable *memory;
  gboolean    replace_null;
  guint       max_length;
  guint       null_max_length;
  GList      *unique_list;
  gboolean    unique;
  // Protects memory and unique_list: the threads that dump the table share them
  GMutex lock;
};

/* Returns a new GOptionContext holding all of the program's options. */
typedef GOptionContext *(*option_context_factory)(void);

gchar    *remove_new_line(gchar *to);
int       write_file(FILE *file, char *buff, int len);
guint     strcount(gchar *text);
gboolean  m_remove0(gchar *directory, const gchar *filename);
gboolean  m_remove(gchar *directory, const gchar *filename);
GKeyFile *load_config_file(gchar *config_file);
void      load_config_group(GKeyFile *kf, GOptionContext *context, const gchar *group);
void      execute_gstring(MYSQL *conn, GString *ss);
gchar    *replace_escaped_strings(gchar *c);
void      escape_tab_with(gchar *to);
void      load_hash_from_key_file(GKeyFile *kf, GHashTable *set_session_hash, const gchar *group_variables);
void      load_per_table_info_from_key_file(
    GKeyFile *kf, GHashTable *conf_per_table, struct function_pointer *init_function_pointer());
void        report_unknown_config_columns(const gchar *section, const gchar *rule, GHashTable *rules, const gchar *const *columns);
void        refresh_set_session_from_hash(GString *ss, GHashTable *set_session_hash);
void        refresh_set_global_from_hash(GString *ss, GString *sr, GHashTable *set_global_hash);
gboolean    is_table_in_list(gchar *database, gchar *table, gchar **tl);
gboolean    is_mysql_special_tables(gchar *database, gchar *table);
GHashTable *initialize_hash_of_session_variables();
void        load_common_entries(GOptionGroup *main_group);
void        free_hash(GHashTable *set_session_hash);
void        initialize_common_options(option_context_factory factory, const gchar *group);
void        load_tables();
void        free_hash_table(GHashTable *hash);
void        remove_definer(GString *data);
void        remove_definer_from_gchar(char *str);
void        replace_definer_from_string(GString *data, char *_replace);
void        replace_definer_from_gchar(GString *output_data, char *str, char *_replace);
void        update_definer(GString *statement, gchar *replace_definer_str, gboolean skip_definer);
void        print_version(const gchar *program);
gboolean    stream_arguments_callback(const gchar *option_name, const gchar *value, gpointer data, GError **error);
void        initialize_set_names();
void        free_set_names();
gchar      *filter_sequence_schemas(const gchar *create_table);
void        set_session_hash_insert(GHashTable *set_session_hash, const gchar *key, gchar *value);
void        parse_key_file_group(GKeyFile *kf, const gchar *group);
// Before initialize_common_options(): the options on it win over the config files
void set_command_line(gchar **argv);
// --ignore-set: session variables that are not set, matched case-insensitively
extern GList *ignore_set_list;
void          add_to_ignore_set_list(const gchar *value);
gboolean      is_in_ignore_set_list(const gchar *name);
void          remove_ignore_set_session_from_hash(GHashTable *set_session_hash);

/* using fewer than 2 threads can cause mydumper to hang */
#define MIN_THREAD_COUNT 2
#define AUTO_THREADS_PERCENT 80
void check_num_threads();

/* CPUs usable by the process: g_get_num_processors() capped by the cgroup CPU limit */
guint get_available_cpus();
guint cgroup_cpu_limit(const gchar *cpu_max, const gchar *quota, const gchar *period);

gchar *wait_command(int child_pid);

void m_error(const char *fmt, ...);
void m_critical(const char *fmt, ...);
void m_warning(const char *fmt, ...);
void m_message(const char *fmt, ...);
void runtime_message(const char *fmt, ...);
void load_hash_of_all_variables_perproduct_from_key_file(
    GKeyFile *kf, GHashTable *set_session_hash, const gchar *str);
GRecMutex  *g_rec_mutex_new();
gboolean    read_data(FILE *file, GString *data, gboolean *eof, guint *line);
gboolean    should_ignore_error_code(guint error_code);
void        count_ignored_error();
guint       get_ignored_errors();
gchar      *m_date_time_new_now_local();
const char *get_thread_name(void);
gboolean    machine_log_json_enabled(void);

void print_int(const char *_key, int val, gboolean comment);
void print_string(const char *_key, const char *val);
void print_bool(const char *_key, gboolean val);
void print_list(const char *_key, GList *list, gchar *f(void *));
void print_common();

gchar          *get_zstd_cmd();
gchar          *get_gzip_cmd();
char           *double_quoute_protect(char *r);
char           *backtick_protect(char *r);
char           *newline_protect(char *r);
char           *newline_unprotect(char *r);
void            set_thread_name(const char *format, ...);
extern void     trace(const char *format, ...);
extern gboolean debug;
#define message(...)    \
  if (debug)            \
    trace(__VA_ARGS__); \
  else                  \
    runtime_message(__VA_ARGS__);

#define array_elements(A) ((guint)(sizeof(A) / sizeof(A[0])))
#define key_strcmp ((int (*)(const void *, const void *)) & strcmp)

#if !GLIB_CHECK_VERSION(2, 68, 0)
extern guint g_string_replace(GString *string, const gchar *find, const gchar *replace, guint limit);
#endif

#if !GLIB_CHECK_VERSION(2, 36, 0)
extern guint g_get_num_processors(void);
#endif
char         *show_warnings_if_possible(MYSQL *conn);
gboolean      is_engine_in_list(GList *engines, const gchar *engine);
void          set_create_table_engine(GString *statement, const gchar *engine);
gboolean      is_check_constraint_line(const gchar *line);
gboolean      parse_skip_filter(const gchar *value, guint family, struct skip_filter *filter, gchar **error);
void          free_skip_filter(struct skip_filter *filter);
void          print_skip_filter(const gchar *key, const struct skip_filter *filter);
guint         create_table_element_type(const gchar *line);
gchar        *create_table_element_name(const gchar *line);
gchar        *create_table_element_columns(const gchar *line);
int           split_create_table_statement(gchar *statement, GString *create_table_statement, GString *alter_table_statement, GString *alter_table_constraint_statement, gchar *real_table, guint moved_types, const struct skip_filter *skip_indexes, const struct skip_filter *skip_constraints, GHashTable *matched_names, gboolean table_option_modifier(GString *), const gchar *default_engine);
int           global_process_create_table_statement(gchar *statement, GString *create_table_statement, GString *alter_table_statement, GString *alter_table_constraint_statement, gchar *real_table, gboolean split_indexes, gboolean keep_check_constraints, gboolean table_option_modifier(GString *), const gchar *default_engine);
void          parse_object_scope(struct object_scope *object_to_export, gchar *val);
gchar        *build_dbt_key(gchar *a, gchar *b);
gchar        *build_config_file_dbt_key(const gchar *a, const gchar *b);
void          discard_mysql_output(MYSQL *conn);
gboolean      m_query(MYSQL *conn, const gchar *query, void log_fun(const char *, ...), const char *fmt, ...);
gboolean      m_query_verbose(MYSQL *conn, const char *q, void log_fun(const char *, ...), const char *fmt, ...);
gboolean      m_query_warning(MYSQL *conn, const gchar *query, const char *fmt, ...);
gboolean      m_query_critical(MYSQL *conn, const gchar *query, const char *fmt, ...);
MYSQL_RES    *m_store_result(MYSQL *conn, const gchar *query, void log_fun(const char *, ...), const char *fmt, ...);
MYSQL_RES    *m_store_result_free_query(MYSQL *conn, gchar *query, void log_fun(const char *, ...), const char *fmt, ...);
MYSQL_RES    *m_store_result_gstring(MYSQL *conn, GString *query, void log_fun(const char *, ...), const char *fmt, ...);
MYSQL_RES    *m_store_result_critical(MYSQL *conn, const gchar *query, const char *fmt, ...);
MYSQL_RES    *m_use_result(MYSQL *conn, const gchar *query, void log_fun(const char *, ...), const char *fmt, ...);
struct M_ROW *m_store_result_row(MYSQL *conn, const gchar *query, void log_fun_1(const char *, ...), void log_fun_2(const char *, ...), const char *fmt, ...);
struct M_ROW *m_store_result_single_row(MYSQL *conn, const gchar *query, const char *fmt, ...);
void          m_store_result_row_free(struct M_ROW *mr);
gboolean      create_dir(gchar *directory);
gchar        *build_tmp_dir_name();
GThread      *m_thread_new(const gchar *title, GThreadFunc func, gpointer data, const gchar *error_text);
guint         next_throttle_time(guint sleep_time, guint current_value, guint value, guint max_usleep);
void         *monitor_throttling_thread(void *queue);
gchar        *set_names_statement_template(gchar *_set_names);
void          execute_set_names(MYSQL *conn, gchar *_set_names);
gchar        *common_build_schema_table_filename(gchar *_directory, char *database, char *table, const char *suffix);
void          load_options_for_product_from_key_file(GKeyFile *kf,
    const gchar                                      *app,
    int                                               major,
    int                                               secondary,
    int                                               revision);
void         *m_coalesce_hash(GHashTable *ht, gchar *db_table_key, gchar *any_db_key, gchar *any_table_key);
GList        *m_glistsplit(const gchar *str);

#endif
