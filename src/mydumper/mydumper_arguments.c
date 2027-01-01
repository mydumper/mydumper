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
#include <glib/gstdio.h>

#include "mydumper/mydumper_arguments.h"

#include "mydumper/mydumper.h"
#include "mydumper/mydumper_common.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_string_planner_utils.h"

extern guint64                  min_integer_chunk_step_size;
extern guint64                  max_integer_chunk_step_size;
guint                           max_split_of_step_in_integer_chunk = 0;
guint                           max_char_size = 2;
guint                           max_items_per_string_chunk = 5;
guint                           max_time_per_select = MAX_TIME_PER_SELECT;
enum sync_thread_lock_mode      sync_thread_lock_mode = AUTO;
const gchar                    *compress_method = NULL;
gboolean                        split_integer_tables = TRUE;
const gchar                    *rows_file_extension = SQL;
enum output_format              output_format = SQL_INSERT;
gchar                          *output_directory_str = NULL;
gboolean                        masquerade_filename = FALSE;
guint                           trx_tables = 1;
gboolean                        use_single_column = FALSE;
gboolean                        split_string_pk = FALSE;
gboolean                        string_pk_planner_metadata_enabled = TRUE;
guint                           string_pk_planner_timeout_seconds = 30;
guint                           string_pk_planner_max_probes = 64;
guint                           string_pk_planner_max_prefixes = 256;
guint64                         string_pk_planner_min_rows = 1000000;
guint64                         string_pk_planner_target_rows_per_prefix = 0;
gchar                          *string_pk_planner_strategy_str = NULL;
enum string_pk_planner_strategy string_pk_planner_strategy = STRING_PK_PLANNER_AUTO;
const gchar                    *table_engine_for_view_dependency = MEMORY;
guint                           ftwrl_max_wait_time = 60;
guint                           ftwrl_timeout_retries = 0;
gchar                          *load_data_character_set = NULL;

gboolean arguments_callback(const gchar *option_name, const gchar *value, gpointer data, GError **error)
{
  *error = NULL;
  if (!g_strcmp0(option_name, "--header-set"))
    return set_header_set(value, error);
  if (!g_strcmp0(option_name, "--skip-indexes") || !g_strcmp0(option_name, "--skip-constraints"))
  {
    gboolean            indexes = !g_strcmp0(option_name, "--skip-indexes");
    struct skip_filter *filter = indexes ? &skip_indexes : &skip_constraints;
    gchar              *parse_error = NULL;
    free_skip_filter(filter);
    if (!parse_skip_filter(value, indexes ? ELEMENT_INDEX_TYPES : ELEMENT_CONSTRAINT_TYPES, filter, &parse_error))
      m_critical("%s: %s", option_name, parse_error);
    return TRUE;
  }
  if (g_strstr_len(option_name, 10, "--compress") || g_strstr_len(option_name, 2, "-c"))
  {
    if (value == NULL)
    {
      if (g_find_program_in_path(ZSTD))
      {
        compress_method = ZSTD;
        return TRUE;
      }
      else if (g_find_program_in_path(GZIP))
      {
        compress_method = GZIP;
        return TRUE;
      }
      return FALSE;
    }
    if (!g_ascii_strcasecmp(value, GZIP))
    {
      compress_method = GZIP;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, ZSTD))
    {
      compress_method = ZSTD;
      return TRUE;
    }
  }
  if (g_strstr_len(option_name, 11, "--rows-hard"))
  {
    if (value != NULL)
    {
      if (!parse_rows_per_chunk(value, &min_integer_chunk_step_size, &max_integer_chunk_step_size, &max_integer_chunk_step_size, "Invalid option on --rows-hard"))
      {
      }
      return TRUE;
    }
    return FALSE;
  }
  if (!g_strcmp0(option_name, "--no-trx-tables"))
  {
    if (value)
      m_error("--no-trx-tables doesn't accept any argument");
    trx_tables = 0;
    return TRUE;
  }
  if (!g_strcmp0(option_name, "--trx-tables"))
  {
    if (value)
      trx_tables = atoi(value);
    else
      trx_tables = 1;
    return TRUE;
  }
  if (g_strstr_len(option_name, 6, "--rows") || g_strstr_len(option_name, 2, "-r"))
  {
    if (value != NULL)
      split_integer_tables = parse_rows_per_chunk(value, &min_chunk_step_size, &starting_chunk_step_size, &max_chunk_step_size, "Invalid option on --rows");
    return TRUE;
  }
  if (!g_strcmp0(option_name, "--string-pk-planner"))
  {
    if (!string_pk_planner_strategy_from_string(value, &string_pk_planner_strategy))
    {
      g_critical("--string-pk-planner accepts: auto, metadata, recursive");
    }
    g_free(string_pk_planner_strategy_str);
    string_pk_planner_strategy_str = g_strdup(string_pk_planner_strategy_name(string_pk_planner_strategy));
    return TRUE;
  }
  if (!g_strcmp0(option_name, "--string-pk-planner-timeout"))
  {
    if (value == NULL)
    {
      return FALSE;
    }
    string_pk_planner_timeout_seconds = (guint)g_ascii_strtoull(value, NULL, 10);
    return TRUE;
  }
  if (!g_strcmp0(option_name, "--string-pk-planner-max-probes"))
  {
    if (value == NULL)
    {
      return FALSE;
    }
    string_pk_planner_max_probes = (guint)g_ascii_strtoull(value, NULL, 10);
    return TRUE;
  }
  if (!g_strcmp0(option_name, "--string-pk-planner-max-prefixes"))
  {
    if (value == NULL)
    {
      return FALSE;
    }
    string_pk_planner_max_prefixes = (guint)g_ascii_strtoull(value, NULL, 10);
    return TRUE;
  }
  if (!g_strcmp0(option_name, "--string-pk-planner-min-rows"))
  {
    if (value == NULL)
    {
      return FALSE;
    }
    string_pk_planner_min_rows = g_ascii_strtoull(value, NULL, 10);
    return TRUE;
  }
  if (!g_strcmp0(option_name, "--string-pk-planner-target-rows-per-prefix"))
  {
    if (value == NULL)
    {
      return FALSE;
    }
    string_pk_planner_target_rows_per_prefix = g_ascii_strtoull(value, NULL, 10);
    return TRUE;
  }
  if (g_strstr_len(option_name, 8, "--format"))
  {
    if (value == NULL)
      return FALSE;
    if (!g_ascii_strcasecmp(value, INSERT_ARG))
    {
      output_format = SQL_INSERT;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, LOAD_DATA_ARG))
    {
      load_data = TRUE;
      rows_file_extension = DAT;
      output_format = LOAD_DATA;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, CSV_ARG))
    {
      csv = TRUE;
      rows_file_extension = DAT;
      output_format = CSV;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, CLICKHOUSE_ARG))
    {
      clickhouse = TRUE;
      rows_file_extension = DAT;
      output_format = CLICKHOUSE;
      return TRUE;
    }
  }
  if (!g_strcmp0(option_name, "--sync-thread-lock-mode"))
  {
    if (!g_ascii_strcasecmp(value, "AUTO"))
    {
      sync_thread_lock_mode = AUTO;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, "FTWRL"))
    {
      sync_thread_lock_mode = FTWRL;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, "LOCK_ALL"))
    {
      sync_thread_lock_mode = LOCK_ALL;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, "GTID"))
    {
      sync_thread_lock_mode = GTID;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, "SNAP_CLONE"))
    {
      sync_thread_lock_mode = SNAP_CLONE;
      return TRUE;
    }

    if (!g_ascii_strcasecmp(value, "NO_LOCK"))
    {
      sync_thread_lock_mode = NO_LOCK;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, "SAFE_NO_LOCK"))
    {
      sync_thread_lock_mode = SAFE_NO_LOCK;
      return TRUE;
    }
  }

  if (!g_strcmp0(option_name, "--default-character-set"))
  {
    gchar **value_split = g_strsplit(value, ",", 2);
    if (!value_split)
      return FALSE;
    set_names_in_conn_for_sct = g_strdup(value_split[0]);
    if (g_strv_length(value_split) > 1)
      set_names_in_conn_by_default = g_strdup(value_split[1]);
    else
      set_names_in_conn_by_default = set_names_in_conn_for_sct;
    g_strfreev(value_split);
    return TRUE;
  }
  if (!g_strcmp0(option_name, "--set-names"))
  {
    gchar **value_split = g_strsplit(value, ",", 2);
    if (!value_split)
      return FALSE;
    set_names_in_file_for_sct = g_strdup(value_split[0]);
    if (g_strv_length(value_split) > 1)
      set_names_in_file_by_default = g_strdup(value_split[1]);
    else
      set_names_in_file_by_default = set_names_in_file_for_sct;
    g_strfreev(value_split);
    return TRUE;
  }

  return common_arguments_callback(option_name, value, data, error);
}

static GOptionEntry entries[] = {
    {"outputdir", 'o', 0, G_OPTION_ARG_FILENAME, &output_directory_str,
        "Directory to output files to", NULL},
    {"clear", 0, 0, G_OPTION_ARG_NONE, &clear_dumpdir,
        "Clear output directory before dumping", NULL},
    {"dirty", 0, 0, G_OPTION_ARG_NONE, &dirty_dumpdir,
        "Overwrite output directory without clearing (beware of leftower chunks)", NULL},
    {"merge", 0, 0, G_OPTION_ARG_NONE, &merge_dumpdir,
        "Merge the metadata with previous backup and overwrite output directory without clearing (beware of leftower chunks)", NULL},
    {"stream", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &stream_arguments_callback,
        "It will stream over STDOUT once the files has been written. "
        "Accepts NO_STREAM, NO_DELETE, NO_STREAM_AND_NO_DELETE, UNPACK and TRADITIONAL "
        "which is the default value and used if no parameter is given",
        NULL},
    {"logfile", 'L', 0, G_OPTION_ARG_FILENAME, &logfile,
        "Log file name to use, by default stderr is used", NULL},
    {"disk-limits", 0, 0, G_OPTION_ARG_STRING, &disk_limits,
        "Set the limit to pause and resume if determines there is no enough disk space."
        "Accepts values like: '<resume>:<pause>' in MB."
        "For instance: 100:500 will pause when there is only 100MB free and will "
        "resume if 500MB are available",
        NULL},
    {"masquerade-filename", 0, 0, G_OPTION_ARG_NONE, &masquerade_filename,
        "Masquerades the filenames", NULL},
    {"kill-at-once", 'k', 0, G_OPTION_ARG_NONE, &kill_at_once,
        "When Ctrl+c is pressed it immediately terminates the process", NULL},
    {"ftwrl-max-wait-time", 0, 0, G_OPTION_ARG_INT, &ftwrl_max_wait_time,
        "Sets the max time that we are going to wait before kill the FLUSH TABLES related commands. Default: 60", NULL},
    {"ftwrl-timeout-retries", 0, 0, G_OPTION_ARG_INT, &ftwrl_timeout_retries,
        "Sets the amount of retries before give up acquiring FLUSH TABLES. Default: 0, never gives up.", NULL},
    {"replica-data", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &common_arguments_callback,
        "Includes the replica information", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry extra_entries[] = {
    {"chunk-filesize", 'F', 0, G_OPTION_ARG_INT, &chunk_filesize,
        "Split data files into pieces of this size in MB. Useful for myloader multi-threading.", NULL},
    {"exit-if-broken-table-found", 0, 0, G_OPTION_ARG_NONE, &exit_if_broken_table_found,
        "Exits if a broken table has been found", NULL},
    {"skip-set-statements", 0, 0, G_OPTION_ARG_NONE, &skip_set_statements,
        "Do not send the SET statements of the session and global variables: for servers without the variables of MySQL. SQL_MODE is still written in the backup", NULL},
    {"ignore-set", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "List of session variables that are not set on the connections, from the defaults and [mydumper_session_variables]. "
        "An ignored SQL_MODE is still written in the backup",
        NULL},
    {"skip-column-type-check", 0, 0, G_OPTION_ARG_NONE, &skip_column_type_check,
        "Do not stop when a column of a non numeric DATA_TYPE is sent as a number: for servers whose DATA_TYPE are not the ones of MySQL", NULL},
    {"build-empty-files", 'e', 0, G_OPTION_ARG_NONE, &build_empty_files,
        "Build dump files even if no data available from table", NULL},
    {"no-check-generated-fields", 0, 0, G_OPTION_ARG_NONE, &ignore_generated_fields,
        "Queries related to generated fields are not going to be executed."
        "It will lead to restoration issues if you have generated columns",
        NULL},
    {"bulk-metadata-prefetch", 0, 0, G_OPTION_ARG_NONE, &bulk_metadata_prefetch,
        "Prefetch JSON and generated column metadata in bulk at startup. "
        "Significantly faster for dumping many tables, but slower for small dumps with -T",
        NULL},
    {"order-by-primary", 0, 0, G_OPTION_ARG_NONE, &order_by_primary_key,
        "Sort the data by Primary Key or Unique key if no primary key exists", NULL},
    {"compact", 0, 0, G_OPTION_ARG_NONE, &compact,
        "Give less verbose output. Disables header/footer constructs.", NULL},
    {"header-set", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "List of the SET statements written in the header of the .sql files: VARIABLE=VALUE writes the value as given. "
        "For a bare VARIABLE, SQL_MODE writes the SQL_MODE mydumper prepares for the backup (detected and adjusted, or the configured one), "
        "TIME_ZONE writes '+00:00', or the session time zone with --skip-tz-utc, and any other variable its value in the session of mydumper "
        "(SELECT @@SESSION.<var>, after the session variables are applied). Empty writes none. "
        "Default: FOREIGN_KEY_CHECKS=0,SQL_MODE,TIME_ZONE, without SQL_MODE with --compact and without TIME_ZONE with --skip-tz-utc. "
        "SET NAMES is set by --set-names",
        NULL},
    {"compress", 'c', G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Compress output files using: gzip and zstd. Options: gzip and zstd. Default: gzip. On future releases the default will be zstd", NULL},
    {"use-defer", 0, 0, G_OPTION_ARG_NONE, &use_defer,
        "Use defer integer sharding until all non-integer PK tables processed (saves RSS for huge quantities of tables)", NULL},
    {"check-row-count", 0, 0, G_OPTION_ARG_NONE, &check_row_count,
        "Run SELECT COUNT(*) and fail mydumper if dumped row count is different", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry lock_entries[] = {
    {"tidb-snapshot", 'z', 0, G_OPTION_ARG_STRING, &tidb_snapshot,
        "Snapshot to use for TiDB", NULL},
    {"sync-thread-lock-mode", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "There are 5 modes that can be use to sync: SAFE_NO_LOCK, FTWRL, LOCK_ALL, SNAP_CLONE and GTID. "
        "SNAP_CLONE (Percona Server 5.7+) clones one consistent snapshot into all the threads without locking. "
        "If you don't need a consistent backup, use: NO_LOCK. More info https://mydumper.github.io/mydumper/docs/html/locks.html. "
        "Default: AUTO which uses the best option depending on the database vendor",
        NULL},
    {"use-savepoints", 0, 0, G_OPTION_ARG_NONE, &use_savepoints,
        "Deprecated: savepoints are always used to release the metadata locks of the tables after each job", NULL},
    {"no-backup-locks", 0, 0, G_OPTION_ARG_NONE, &no_backup_locks,
        "Do not use Percona backup locks", NULL},
    {"trx-tables", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "The backup process changes, if we know that we are exporting transactional tables only", NULL},
    {"no-trx-tables", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Indicates that some or all are not transactional tables. "
        "Locks will take longer to be released, as it needs to determine which tables are not transactional and export them before releasing global lock",
        NULL},
    {"skip-ddl-locks", 0, 0, G_OPTION_ARG_NONE, &skip_ddl_locks,
        "Do not send DDL locks when possible", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry query_running_entries[] = {
    {"long-query-retries", 0, 0, G_OPTION_ARG_INT, &long_query_retries,
        "Retry checking for long queries, default 0 (do not retry)", NULL},
    {"long-query-retry-interval", 0, 0, G_OPTION_ARG_INT, &long_query_retry_interval,
        "Time to wait before retrying the long query check in seconds, default 60", NULL},
    {"long-query-guard", 'l', 0, G_OPTION_ARG_INT, &long_query,
        "Set long query timer in seconds, default 60", NULL},
    {"kill-long-queries", 'K', 0, G_OPTION_ARG_NONE, &killqueries,
        "Kill long running queries (instead of aborting)", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry exec_entries[] = {
    {"exec-threads", 0, 0, G_OPTION_ARG_INT, &num_exec_threads,
        "Amount of threads to use with --exec", NULL},
    {"exec", 0, 0, G_OPTION_ARG_STRING, &exec_command,
        "Command to execute using the file as parameter", NULL},
    {"exec-per-thread", 0, 0, G_OPTION_ARG_STRING, &exec_per_thread,
        "Set the command that will receive by STDIN and write in the STDOUT into the output file", NULL},
    {"exec-per-thread-extension", 0, 0, G_OPTION_ARG_STRING, &exec_per_thread_extension,
        "Set the extension for the STDOUT file when --exec-per-thread is used", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry daemon_entries[] = {
    {"daemon", 'D', 0, G_OPTION_ARG_NONE, &daemon_mode,
        "Enable daemon mode", NULL},
    {"snapshot-interval", 'I', 0, G_OPTION_ARG_INT, &snapshot_interval,
        "Interval between each dump snapshot (in minutes), requires --daemon, "
        "default 60",
        NULL},
    {"snapshot-count", 'X', 0, G_OPTION_ARG_INT, &snapshot_count, "number of snapshots, default 2", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry chunks_entries[] = {
    {"max-time-per-select", 0, 0, G_OPTION_ARG_INT, &max_time_per_select,
        "Maximum amount of seconds that a select should take. Default: 2", NULL},
    {"max-threads-per-table", 0, 0, G_OPTION_ARG_INT, &max_threads_per_table,
        "Maximum number of threads per table to use, defaults to --threads", NULL},
    {"use-single-column", 0, 0, G_OPTION_ARG_NONE, &use_single_column,
        "It will ignore if the table has multiple columns and use only the first column to split the table", NULL},
    {"split-string-pk", 0, 0, G_OPTION_ARG_NONE, &split_string_pk,
        "Enables the split of string primary keys", NULL},
    {"rows", 'r', 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Splitting tables into chunks of this many rows. It can be MIN:START_AT:MAX. MAX can be 0 which means that there is no limit. It will double the chunk size if query takes less than 1 second and half of the size if it is more than 2 seconds", NULL},
    {"rows-hard", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "This set the MIN and MAX limit when even if --rows is 0", NULL},
    {"max-split-of-step-in-integer-chunk", 0, 0, G_OPTION_ARG_INT, &max_split_of_step_in_integer_chunk,
        "Limits the number of times a step in the integer chunk will be split. Default: 0 which means no limit, it will cut based on the information of the rows in the EXPLAIN", NULL},
    {"max-char-size", 0, 0, G_OPTION_ARG_INT, &max_char_size,
        "When the primary key is an string, it will split up to this amount of character. Default: 2", NULL},
    {"max-items-per-string-chunk", 0, 0, G_OPTION_ARG_INT, &max_items_per_string_chunk,
        "Limits the amount of string will be covered in a string chunk. Default: 5. 0 means no limit, it will cut based on the information of the rows in the EXPLAIN", NULL},
    {"string-pk-planner", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Planner for string primary keys. Options: auto, metadata, recursive. Default: auto", NULL},
    {"string-pk-planner-timeout", 0, 0, G_OPTION_ARG_INT, &string_pk_planner_timeout_seconds,
        "Maximum planner time per table in seconds. Default: 30", NULL},
    {"string-pk-planner-max-probes", 0, 0, G_OPTION_ARG_INT, &string_pk_planner_max_probes,
        "Maximum number of planner probes per table. Default: 64", NULL},
    {"string-pk-planner-max-prefixes", 0, 0, G_OPTION_ARG_INT, &string_pk_planner_max_prefixes,
        "Maximum number of root prefixes generated by the metadata-assisted planner. Default: 256", NULL},
    {"string-pk-planner-min-rows", 0, 0, G_OPTION_ARG_INT, &string_pk_planner_min_rows,
        "Minimum estimated rows before auto planner attempts metadata-assisted prefix planning. Default: 1000000", NULL},
    {"string-pk-planner-target-rows-per-prefix", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Target rows per prefix chunk for the metadata-assisted planner. 0 (default) derives it from table rows / --string-pk-planner-max-prefixes; a positive value is used directly and the planner deepens prefixes until reached. Bounded by --max-char-size (depth) and --string-pk-planner-max-prefixes (count). Default: 0", NULL},
    {"split-partitions", 0, 0, G_OPTION_ARG_NONE, &split_partitions,
        "Dump partitions into separate files. This option overrides the --rows option for partitioned tables.", NULL},
    {"partition-per-file", 0, 0, G_OPTION_ARG_NONE, &partition_per_file,
        "Dump each partition into its own data files, which hold the rows of that partition only. Implies --split-partitions. The file number of each partition is in the metadata file", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

/* Moved to checksum.c
static GOptionEntry checksum_entries[] = {
    {"checksum-all", 'M', 0, G_OPTION_ARG_NONE, &dump_checksums,
      "Dump checksums for all elements", NULL},
    {"data-checksums", 0, 0, G_OPTION_ARG_NONE, &data_checksums,
      "Dump table checksums with the data", NULL},
    {"schema-checksums", 0, 0, G_OPTION_ARG_NONE, &schema_checksums,
      "Dump schema table and view creation checksums (enabled by default)", NULL},
    {"no-schema-checksums", 0, G_OPTION_FLAG_REVERSE, G_OPTION_ARG_NONE, &schema_checksums,
      "Disable schema checksums", NULL},
    {"routine-checksums", 0, 0, G_OPTION_ARG_NONE, &routine_checksums,
      "Dump triggers, functions and routines checksums", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};
*/

static GOptionEntry filter_entries[] = {
    {"database", 'B', 0, G_OPTION_ARG_STRING, &source_db,
        "Comma delimited list of databases to dump", NULL},
    {"ignore-engines", 'i', 0, G_OPTION_ARG_STRING, &ignore_engines_str,
        "Comma delimited list of storage engines to ignore", NULL},
    {"use-information-schema", 0, 0, G_OPTION_ARG_NONE, &use_information_schema,
        "For servers without SHOW TABLE STATUS, like ClickHouse: list the tables from information_schema.TABLES, "
        "and take the CREATE statement from the last column of SHOW CREATE DATABASE (sent without IF NOT EXISTS) and SHOW CREATE TABLE",
        NULL},
    {"where", 0, 0, G_OPTION_ARG_STRING, &where_option,
        "Dump only selected records.", NULL},
    {"updated-since", 'U', 0, G_OPTION_ARG_INT, &updated_since,
        "Use Update_time to dump only tables updated in the last U days", NULL},
    {"partition-regex", 0, 0, G_OPTION_ARG_STRING, &partition_regex,
        "Regex to filter by partition name, requires --split-partitions", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry objects_entries[] = {
    {"no-schemas", 'm', 0, G_OPTION_ARG_NONE, &no_schemas,
        "Do not dump table schemas with the data and triggers", NULL},
    {"all-tablespaces", 'Y', 0, G_OPTION_ARG_NONE, &dump_tablespaces,
        "Dump all the tablespaces.", NULL},
    {"no-data", 'd', 0, G_OPTION_ARG_NONE, &no_data,
        "Do not dump table data", NULL},
    {"triggers", 'G', 0, G_OPTION_ARG_NONE, &dump_triggers,
        "Dump triggers. By default, it do not dump triggers", NULL},
    {"events", 'E', 0, G_OPTION_ARG_NONE, &dump_events,
        "Dump events. By default, it do not dump events", NULL},
    {"routines", 'R', 0, G_OPTION_ARG_NONE, &dump_routines,
        "Dump stored procedures and functions. By default, it does not dump stored procedures nor functions", NULL},
    {"skip-constraints", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Remove the constraints from the CREATE TABLE statement. Without a value (or with 1 or true) every FOREIGN KEY and CHECK constraint; "
        "--skip-constraints=<list> only the ones of the list: FOREIGN, CHECK and names in backticks, as --skip-constraints=CHECK,`fk_parent`. "
        "By default, the statement is not modified",
        NULL},
    {"skip-indexes", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Remove the indexes from the CREATE TABLE statement. Without a value (or with 1 or true) every secondary index; "
        "--skip-indexes=<list> only the ones of the list: UNIQUE, SECONDARY, FULLTEXT, SPATIAL and names in backticks, as --skip-indexes=FULLTEXT,`idx_title`. "
        "The PRIMARY KEY, and an index on the AUTO_INCREMENT column, are kept. By default, the statement is not modified",
        NULL},
    {"skip-invisible-columns", 0, 0, G_OPTION_ARG_NONE, &skip_invisible_columns,
        "Do not dump the values of the invisible columns. Only the values: the columns are still in the CREATE TABLE statement, "
        "and get NULL, their default or a new AUTO_INCREMENT value when the backup is restored. By default, the values are dumped",
        NULL},
    {"skip-metadata-sorting", 0, 0, G_OPTION_ARG_NONE, &skip_metadata_sorting,
        "Skip sorting tables/databases in metadata file. Saves 30-60s on 250K+ tables. "
        "Only affects metadata file readability, not restore functionality",
        NULL},
    {"views-as-tables", 0, 0, G_OPTION_ARG_NONE, &views_as_tables,
        "Export VIEWs as they were tables", NULL},
    {"no-views", 'W', 0, G_OPTION_ARG_NONE, &no_dump_views,
        "Do not dump VIEWs", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry statement_entries[] = {
    {"format", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Set the output format which can be INSERT, LOAD_DATA, CSV or CLICKHOUSE. "
        "Default: INSERT",
        NULL},
    {"include-header", 0, 0, G_OPTION_ARG_NONE, &include_header,
        "When --format is CSV or LOAD_DATA, it will include the header with the column name", NULL},
    {"fields-terminated-by", 0, 0, G_OPTION_ARG_STRING, &fields_terminated_by_ld,
        "Defines the character that is written between fields", NULL},
    {"fields-enclosed-by", 0, 0, G_OPTION_ARG_STRING, &fields_enclosed_by_ld,
        "Defines the character to enclose fields. Default: \"", NULL},
    {"fields-escaped-by", 0, 0, G_OPTION_ARG_STRING, &fields_escaped_by,
        "Single character that is going to be used to escape characters in the"
        "LOAD DATA statement, default: '\\' ",
        NULL},
    {"lines-starting-by", 0, 0, G_OPTION_ARG_STRING, &lines_starting_by_ld,
        "Adds the string at the beginning of each row. When --format is LOAD_DATA or CSV, "
        "it is added to the LOAD DATA statement. It affects INSERT INTO statements "
        "also when it is used.",
        NULL},
    {"lines-terminated-by", 0, 0, G_OPTION_ARG_STRING, &lines_terminated_by_ld,
        "Adds the string at the end of each row. When --format is LOAD_DATA or CSV, "
        "added to the LOAD DATA statement. It affects INSERT INTO statements "
        "also when it is used.",
        NULL},
    {"statement-terminated-by", 0, 0, G_OPTION_ARG_STRING, &statement_terminated_by_ld,
        "This might never be used, unless you know what are you doing", NULL},
    {"insert-ignore", 'N', 0, G_OPTION_ARG_NONE, &insert_ignore,
        "Dump rows with INSERT IGNORE", NULL},
    {"replace", 0, 0, G_OPTION_ARG_NONE, &replace,
        "Dump rows with REPLACE", NULL},
    {"complete-insert", 0, 0, G_OPTION_ARG_NONE, &complete_insert,
        "Use complete INSERT statements that include column names", NULL},
    {"system-versioning-history", 0, 0, G_OPTION_ARG_NONE, &system_versioning_history,
        "On MariaDB, dump all the rows of the system-versioned tables, including the history, with their ROW START and ROW END columns. "
        "Restoring them needs MariaDB 10.11 or newer",
        NULL},
    {"hex-blob", 0, 0, G_OPTION_ARG_NONE, &hex_blob,
        "Dump binary columns using hexadecimal notation", NULL},
    {"skip-definer", 0, 0, G_OPTION_ARG_NONE, &skip_definer,
        "Removes DEFINER from the CREATE statement. By default, statements are not modified", NULL},
    {"replace-definer", 0, 0, G_OPTION_ARG_STRING, &replace_definer,
        "Replaces the user in the DEFINER by the new string. By default, statements are not modified", NULL},
    {"statement-size", 's', 0, G_OPTION_ARG_INT, &statement_size,
        "Attempted size of INSERT statement in bytes, default 1000000", NULL},
    {"tz-utc", 0, G_OPTION_FLAG_REVERSE, G_OPTION_ARG_NONE, &skip_tz,
        "SET TIME_ZONE='+00:00' at top of dump to allow dumping of TIMESTAMP data "
        "when a server has data in different time zones or data is being moved "
        "between servers with different time zones, defaults to on use "
        "--skip-tz-utc to disable.",
        NULL},
    {"skip-tz-utc", 0, 0, G_OPTION_ARG_NONE, &skip_tz,
        "Doesn't add SET TIMEZONE on the backup files", NULL},
    {"set-names", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Accepts a list of up to 2 charsets, and adds 'SET NAMES' with the proper charset from the list, where the first item is used for the schema files and the second item is used for the data files. Use it at your own risk as it might cause inconsistencies #1974. Default: binary,binary", NULL},
    {"default-character-set", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Accepts a list of up to 2 charsets, and executes 'SET NAMES' with the proper charset from the list, where the first item is used when executes SHOW CREATE TABLE and the second item is used for the rest. Use it at your own risk as it might cause inconsistencies #1974. Default: auto,binary. auto means that it is going to use the table character set.", NULL},
    {"load-data-character-set", 0, 0, G_OPTION_ARG_STRING, &load_data_character_set,
        "Sets the character that will be added to the CHARACTER SET clause in the LOAD DATA statement. The rows are read in this character set. Use it at your own risk as it might cause inconsistencies. Default: binary, the values are written as they are stored", NULL},
    {"table-engine-for-view-dependency", 0, 0, G_OPTION_ARG_STRING, &table_engine_for_view_dependency,
        "Table engine to be used for the CREATE TABLE statement for temporary tables when using views", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

// Options removed since v1.0 that are still accepted with a warning (#2282)
static const struct removed_option removed_options[] = {
    {NULL, 0, FALSE, NULL, NULL, NULL}};

GOptionContext *load_contex_entries()
{
  GOptionContext *context = g_option_context_new("multi-threaded MySQL dumping");

  GOptionGroup *main_group =
      g_option_group_new("main", "Main Options", "Main Options", NULL, NULL);
  g_option_group_add_entries(main_group, first_common_entries);
  g_option_group_add_entries(main_group, entries);
  g_option_group_add_entries(main_group, common_entries);

  load_connection_entries(context);

  GOptionGroup *filter_group = load_regex_entries(context);
  g_option_group_add_entries(filter_group, filter_entries);
  g_option_group_add_entries(filter_group, common_filter_entries);

  GOptionGroup *lock_group = g_option_group_new("lock", "Lock Options", "Lock Options", NULL, NULL);
  g_option_group_add_entries(lock_group, lock_entries);
  g_option_context_add_group(context, lock_group);

  GOptionGroup *pmm_group = g_option_group_new("pmm", "PMM Options", "PMM Options", NULL, NULL);
  g_option_group_add_entries(pmm_group, pmm_entries);
  g_option_context_add_group(context, pmm_group);

  GOptionGroup *exec_group = g_option_group_new("exec", "Exec Options", "Exec Options", NULL, NULL);
  g_option_group_add_entries(exec_group, exec_entries);
  g_option_context_add_group(context, exec_group);

  GOptionGroup *query_running_group = g_option_group_new("query_running", "If long query running found:", "If long query running found:", NULL, NULL);
  g_option_group_add_entries(query_running_group, query_running_entries);
  g_option_context_add_group(context, query_running_group);

  GOptionGroup *chunks_group = g_option_group_new("job", "Job Options", "Job Options", NULL, NULL);
  g_option_group_add_entries(chunks_group, chunks_entries);
  g_option_context_add_group(context, chunks_group);

  GOptionGroup *checksum_group = g_option_group_new("checksum", "Checksum Options", "Checksum Options", NULL, NULL);
  g_option_group_add_entries(checksum_group, common_checksum_entries);
  //  g_option_group_add_entries(checksum_group, checksum_entries);
  g_option_context_add_group(context, checksum_group);

  GOptionGroup *objects_group = g_option_group_new("objects", "Objects Options", "Objects Options", NULL, NULL);
  g_option_group_add_entries(objects_group, objects_entries);
  g_option_context_add_group(context, objects_group);

  GOptionGroup *statement_group = g_option_group_new("statement", "Statement Options", "Statement Options", NULL, NULL);
  g_option_group_add_entries(statement_group, statement_entries);
  g_option_context_add_group(context, statement_group);

  GOptionGroup *extra_group = g_option_group_new("extra", "Extra Options", "Extra Options", NULL, NULL);
  g_option_group_add_entries(extra_group, extra_entries);
  g_option_context_add_group(context, extra_group);

  GOptionGroup *daemon_group = g_option_group_new("daemongroup", "Daemon Options", "daemon", NULL, NULL);
  g_option_group_add_entries(daemon_group, daemon_entries);
  g_option_context_add_group(context, daemon_group);

  add_removed_option_entries(context, removed_options);

  g_option_context_set_help_enabled(context, FALSE);

  g_option_context_set_main_group(context, main_group);

  return context;
}
