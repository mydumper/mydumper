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

#include "myloader/myloader_arguments.h"

#include "myloader/myloader_checkpoint.h"
#include "myloader/myloader_deps.h"
#include "myloader/myloader_global.h"

gchar          *optimize_keys_str = NULL;
gchar          *checksum_str = NULL;
gboolean        set_gtid_purge = FALSE;
gchar          *fifo_directory = NULL;
gchar          *load_data_tmp_directory = NULL;
gboolean        show_warnings = FALSE;
gboolean        mysqldump = FALSE;
gboolean        drop_database = FALSE;
extern gboolean local_infile;
extern guint    max_transaction_size;
extern guint    optimize_keys_batchsize;
guint64         max_statement_size = 0;
guint           statement_buffer_shrink_threshold_mb = 2;

// --skip-indexes and --skip-constraints: what they skip (#2469)
struct skip_filter skip_indexes = {0, NULL, FALSE, NULL};
struct skip_filter skip_constraints = {0, NULL, FALSE, NULL};

static void append_normalized_sql(GString *buffer, const gchar *command)
{
  gchar *normalized = g_strdup(command);
  g_strstrip(normalized);

  while (normalized[0] != '\0' && normalized[strlen(normalized) - 1] == ';')
  {
    normalized[strlen(normalized) - 1] = '\0';
    g_strstrip(normalized);
  }

  if (normalized[0] == '\0')
  {
    g_free(normalized);
    return;
  }

  g_string_append(buffer, normalized);
  g_string_append(buffer, ";\n");
  g_free(normalized);
}

void aws_session_command_append(const gchar *command)
{
  if (command == NULL)
    return;
  if (aws_session_commands == NULL)
    aws_session_commands = g_string_new(NULL);
  append_normalized_sql(aws_session_commands, command);
}

gboolean arguments_callback(const gchar *option_name, const gchar *value, gpointer data, GError **error)
{
  *error = NULL;
  if (!g_strcmp0(option_name, "--optimize-keys"))
  {
    optimize_keys_str = g_strdup(value);
    if (value == NULL || !g_strcmp0(value, "1"))
    {
      optimize_keys_per_table = TRUE;
      optimize_keys_all_tables = FALSE;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, SKIP))
    {
      optimize_keys = FALSE;
      optimize_keys_per_table = FALSE;
      optimize_keys_all_tables = FALSE;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, AFTER_IMPORT_PER_TABLE))
    {
      optimize_keys_per_table = TRUE;
      optimize_keys_all_tables = FALSE;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, AFTER_IMPORT_ALL_TABLES))
    {
      optimize_keys_all_tables = TRUE;
      optimize_keys_per_table = FALSE;
      return TRUE;
    }
    g_critical("--optimize-keys accepts: after_import_per_table (default value), after_import_all_tables");
  }
  else if (!g_strcmp0(option_name, "--skip-indexes") || !g_strcmp0(option_name, "--skip-constraints"))
  {
    gboolean            indexes = !g_strcmp0(option_name, "--skip-indexes");
    struct skip_filter *filter = indexes ? &skip_indexes : &skip_constraints;
    gchar              *parse_error = NULL;
    free_skip_filter(filter);
    if (!parse_skip_filter(value, indexes ? ELEMENT_INDEX_TYPES : ELEMENT_CONSTRAINT_TYPES, filter, &parse_error))
      m_critical("%s: %s", option_name, parse_error);
    return TRUE;
  }
  else if (!g_strcmp0(option_name, "--quote-character"))
  {
    if (!g_ascii_strcasecmp(value, "BACKTICK") || !g_ascii_strcasecmp(value, "BT") || !g_strcmp0(value, "`"))
    {
      identifier_quote_character = BACKTICK;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, "DOUBLE_QUOTE") || !g_ascii_strcasecmp(value, "DQ") || !g_strcmp0(value, "\""))
    {
      identifier_quote_character = DOUBLE_QUOTE;
      return TRUE;
    }
    g_critical("--quote-character accepts: backtick, bt, `, double_quote, dq, \"");
  }
  else if (!g_strcmp0(option_name, "--checksum"))
  {
    checksum_str = g_strdup(value);
    if (value == NULL || !g_ascii_strcasecmp(value, "FAIL"))
    {
      checksum_mode = CHECKSUM_FAIL;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, "WARN"))
    {
      checksum_mode = CHECKSUM_WARN;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, SKIP))
    {
      checksum_mode = CHECKSUM_SKIP;
      return TRUE;
    }
    g_critical("--checksum accepts: fail, warn (default), skip");
  }
  else if (!g_strcmp0(option_name, "--encryption-option"))
  {
    if (parse_encryption_option_mode(value, &encryption_option_mode))
      return TRUE;
    g_critical("--encryption-option accepts: convert (default), remove, keep");
  }
  else if (!g_strcmp0(option_name, "--checkpoint-file"))
  {
    return checkpoint_set_file(value);
  }
  else if (!g_strcmp0(option_name, "--drop-table") || !g_strcmp0(option_name, "-o"))
  {
    overwrite_tables = TRUE;
    if (value)
    {
      if (!g_strcmp0(value, "TRUNCATE"))
      {
        purge_mode = TRUNCATE;
      }
      else if (!g_ascii_strcasecmp(value, "DROP") || !g_strcmp0(value, "") || !g_strcmp0(value, "1"))
      {
        purge_mode = DROP;
      }
      else if (!g_ascii_strcasecmp(value, "DELETE"))
      {
        purge_mode = DELETE;
      }
      else if (!g_ascii_strcasecmp(value, "NONE"))
      {
        purge_mode = NONE;
      }
      else if (!g_ascii_strcasecmp(value, "FAIL"))
      {
        purge_mode = FAIL;
      }
      else if (!g_ascii_strcasecmp(value, SKIP))
      {
        overwrite_tables = FALSE;
        purge_mode = PM_SKIP;
      }
      else
      {
        m_error("Purge mode unknown: %s", value);
        return FALSE;
      }
    }
    else
      purge_mode = DROP;
    return TRUE;
  }
  else if (!g_strcmp0(option_name, "--enable-binlog") || !g_strcmp0(option_name, "-e"))
  {
    if (value == NULL || !g_strcmp0(value, "") || !g_strcmp0(value, "1"))
      enable_binlog = 1;
    else if (!g_strcmp0(value, "0"))
      enable_binlog = 0;
    else if (!g_strcmp0(value, "2"))
      enable_binlog = 2;
    else
    {
      m_error("--enable-binlog accepts 0, 1 or 2, not: %s", value);
      return FALSE;
    }
    return TRUE;
  }
  else if (!g_strcmp0(option_name, "--aws-session-command"))
  {
    aws_session_command_append(value);
    return TRUE;
  }

  return common_arguments_callback(option_name, value, data, error);
}

static GOptionEntry entries[] = {
    {"directory", 'd', 0, G_OPTION_ARG_STRING, &input_directory,
        "Directory of the dump to import", NULL},
    {"logfile", 'L', 0, G_OPTION_ARG_FILENAME, &logfile,
        "Log file name to use, by default stderr is used", NULL},
    {"fifodir", 0, 0, G_OPTION_ARG_FILENAME, &fifo_directory,
        "Directory where the FIFO files will be created when needed. Default: temporary directory will be created", NULL},
    {"load-data-tmp-dir", 0, 0, G_OPTION_ARG_FILENAME, &load_data_tmp_directory,
        "Directory where the FIFO temporary files will be created when needed for LOAD DATA statements. Default: temporary directory will be created", NULL},
    {"database", 'B', 0, G_OPTION_ARG_STRING, &target_db,
        "An alternative database to restore into, or a comma-separated list of source:target pairs to rename only those databases. Eg: db1:restore1,db2:restore2", NULL},
    {"show-warnings", 0, 0, G_OPTION_ARG_NONE, &show_warnings,
        "If enabled, during INSERT IGNORE the warnings will be printed", NULL},
    {"resume", 0, 0, G_OPTION_ARG_NONE, &resume,
        "Expect to find resume file in backup dir and will only process those files. With --checkpoint-file, continue from the checkpoint file instead", NULL},
    {"checkpoint-file", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Append the restore progress to this file, so --resume can continue after a crash. Default: " CHECKPOINT_DEFAULT_FILENAME " in the backup directory. A file name is needed with --stream", NULL},
    {"kill-at-once", 'k', 0, G_OPTION_ARG_NONE, &kill_at_once,
        "When Ctrl+c is pressed it immediately terminates the process", NULL},
    {"mysqldump", 0, 0, G_OPTION_ARG_NONE, &mysqldump,
        "With --stream, the stream is an SQL dump of mysqldump, mariadb-dump or mysqlpump", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry load_from_metadata_entries[] = {
    {"quote-character", 'Q', 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Identifier quote character used in INSERT statements. "
        "Possible values are: BACKTICK, bt, ` for backtick and DOUBLE_QUOTE, dt, \" for double quote. "
        "Default: detect from metadata file if possible, otherwise BACKTICK",
        NULL},
    {"local-infile", 0, 0, G_OPTION_ARG_NONE, &local_infile,
        "Enables the ability to use the 'LOAD DATA LOCAL INFILE' statement"
        "Default: detect from metadata file if possible, otherwise is disabled",
        NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry threads_entries[] = {
    {"max-threads-per-table", 0, 0, G_OPTION_ARG_INT, &max_threads_per_table,
        "Maximum number of threads per table to use, defaults to --threads", NULL},
    {"max-threads-for-index-creation", 0, 0, G_OPTION_ARG_INT, &max_threads_for_index_creation,
        "Maximum number of threads for index creation, defaults to --threads, which is also the maximum", NULL},
    {"max-threads-for-post-actions", 0, 0, G_OPTION_ARG_INT, &max_threads_for_post_creation,
        "Maximum number of threads for post action like: constraints, procedure, views and triggers, default 1", NULL},
    {"max-threads-for-schema-creation", 0, 0, G_OPTION_ARG_INT, &max_threads_for_schema_creation,
        "Maximum number of threads for schema creation, defaults to --threads, which is also the maximum", NULL},
    {"exec-per-thread", 0, 0, G_OPTION_ARG_STRING, &exec_per_thread,
        "Set the command that will receive by STDIN from the input file and write in the STDOUT", NULL},
    {"exec-per-thread-extension", 0, 0, G_OPTION_ARG_STRING, &exec_per_thread_extension,
        "Set the input file extension when --exec-per-thread is used. Otherwise it will be ignored", NULL},
    {"idle-connection-log-threshold", 0, 0, G_OPTION_ARG_INT, &idle_connection_log_threshold,
        "Log how many connections have been waiting for work for more than this amount of seconds, every time that amount changes. "
        "0 disables it. Default: 30",
        NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry execution_entries[] = {
    {"enable-binlog", 'e', G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "0: SET SQL_LOG_BIN=0, the default. 1 (or no value): keep SQL_LOG_BIN, failing if @@SESSION.SQL_LOG_BIN is 0. "
        "2: SET SQL_LOG_BIN=1. Overrides SQL_LOG_BIN in [myloader_session_variables]",
        NULL},
    {"aws-session-command", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Raw SQL executed on every myloader connection after the normal session setup. "
        "Useful for Aurora-specific calls such as CALL mysql.rds_disable_session_binlog().",
        NULL},
    {"optimize-keys", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Creates the table without the indexes unless SKIP is selected. "
        "It will add the indexes right after completing the table restoration by default or after importing all the tables. "
        "Options: AFTER_IMPORT_PER_TABLE, AFTER_IMPORT_ALL_TABLES and SKIP. Default: AFTER_IMPORT_PER_TABLE",
        NULL},
    {"optimize-keys-batchsize", 0, 0, G_OPTION_ARG_INT, &optimize_keys_batchsize,
        "Limits the amount of indexes per ALTER TABLE statement that adds the indexes, defaults: 0 (unlimited)", NULL},
    {"no-schemas", 0, 0, G_OPTION_ARG_NONE, &no_schemas,
        "Do not import table schemas and triggers ", NULL},
    {"disable-redo-log", 0, 0, G_OPTION_ARG_NONE, &disable_redo_log,
        "Disables the REDO_LOG and enables it after, doesn't check initial status", NULL},
    {"checksum", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Treat checksums: skip, fail, warn(default).", NULL},
    {"encryption-option", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "How to restore the encryption options, that are not portable between MySQL/Percona (ENCRYPTION='Y'|'N', DEFAULT ENCRYPTION) "
        "and MariaDB (ENCRYPTED=YES|NO, ENCRYPTION_KEY_ID): CONVERT (default) rewrites them with the syntax of the target server, "
        "REMOVE removes them so the target server defaults are used, KEEP keeps them untouched",
        NULL},
    {"drop-database", 0, 0, G_OPTION_ARG_NONE, &drop_database,
        "Executes a DROP DATABASE if the schema database file is found. ", NULL},
    {"drop-table", 'o', G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Executes or simulates a DROP TABLE if the table already exists. The drop modes can be: FAIL, NONE, DROP, TRUNCATE and DELETE. "
        "If the option is not set, the default is set to: FAIL. "
        "If the option is used without a parameter, the default is: DROP.",
        NULL},
    {"overwrite-unsafe", 0, 0, G_OPTION_ARG_NONE, &overwrite_unsafe,
        "Same as --overwrite-tables but starts data load as soon as possible. May cause InnoDB deadlocks for foreign keys.", NULL},
    {"retry-count", 0, 0, G_OPTION_ARG_INT, &retry_count,
        "Times to retry a DROP TABLE that hit a lock wait timeout, and to replay a transaction rolled back by the server (deadlock or failed COMMIT). 0 disables the replay. Default 10", NULL},
    {"retry-wait", 0, 0, G_OPTION_ARG_INT, &retry_wait,
        "Milliseconds to wait before replaying a rolled back transaction, multiplied by the attempt number. Default 100", NULL},
    {"stream", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &stream_arguments_callback,
        "It will receive the stream from STDIN and create the file in the disk before start processing. "
        "Accepts NO_STREAM, NO_DELETE, NO_STREAM_AND_NO_DELETE, UNPACK and TRADITIONAL "
        "which is the default value and used if no parameter is given",
        NULL},
    {"metadata-refresh-interval", 0, 0, G_OPTION_ARG_INT, &refresh_table_list_interval,
        "Every this amount of tables the internal metadata will be refreshed. "
        "If the amount of tables you have in your metadata file is high, then you should increase this value. Default: 100",
        NULL},
    {"skip-table-sorting", 0, 0, G_OPTION_ARG_NONE, &skip_table_sorting,
        "Starting with largest table is better, but this can be ignored due performance impact when you have high amount of tables", NULL},
    {"set-gtid-purged", 0, 0, G_OPTION_ARG_NONE, &set_gtid_purge,
        "After import, it will execute the SET GLOBAL gtid_purged with the value found on source section of the metadata file", NULL},
    {"num-sequences", 0, 0, G_OPTION_ARG_INT, &num_sequences,
        "Amount of sequences in the backup. It is read from [config] in the metadata file. Default: 0 ", NULL},
    {"statement-buffer-shrink-threshold-mb", 0, 0, G_OPTION_ARG_INT, &statement_buffer_shrink_threshold_mb,
        "Buffer size threshold in megabytes that, when reached, triggers a shrink back to its original size. Default: 2", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry filter_entries[] = {
    {"source-db", 's', 0, G_OPTION_ARG_STRING, &source_db,
        "Database to restore", NULL},
    {"skip-create-table", 0, 0, G_OPTION_ARG_NONE, &skip_create_table,
        "Do not execute the CREATE TABLE statement. By default, it executes the CREATE TABLE statement", NULL},
    {"skip-create-view", 0, 0, G_OPTION_ARG_NONE, &skip_create_view,
        "Do not execute the CREATE VIEW statement. By default, it executes the CREATE VIEW statement", NULL},
    {"skip-create-database", 0, 0, G_OPTION_ARG_NONE, &skip_create_database,
        "Do not execute any CREATE DATABASE statement, when -schema-create.sql file is found or even when -B is used. By default, it executes the CREATE DATABASE statement", NULL},
    {"skip-triggers", 0, 0, G_OPTION_ARG_NONE, &skip_triggers,
        "Do not import triggers. By default, it imports triggers", NULL},
    {"skip-set-statements", 0, 0, G_OPTION_ARG_NONE, &skip_set_statements,
        "Do not send SET statements: neither the session and global variables of the configuration and of the backup, nor the SET statements of the headers of the backup files. For servers that do not have the variables of MySQL, as ClickHouse", NULL},
    {"skip-post", 0, 0, G_OPTION_ARG_NONE, &skip_post,
        "Do not import events, stored procedures and functions. Same as --skip-routines --skip-events. By default, it imports events, stored procedures or functions", NULL},
    {"skip-routines", 0, 0, G_OPTION_ARG_NONE, &skip_routines,
        "Do not import stored procedures and functions. By default, it imports stored procedures and functions", NULL},
    {"skip-events", 0, 0, G_OPTION_ARG_NONE, &skip_events,
        "Do not import events. By default, it imports events", NULL},
    {"skip-constraints", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Do not import constraints. Without a value (or with 1 or true) every FOREIGN KEY and CHECK constraint; "
        "--skip-constraints=<list> only the ones of the list: FOREIGN, CHECK and names in backticks, "
        "as --skip-constraints=CHECK,`fk_parent`. By default, it imports constraints",
        NULL},
    {"skip-indexes", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "Do not import secondary indexes on InnoDB tables. Without a value (or with 1 or true) every one; "
        "--skip-indexes=<list> only the ones of the list: UNIQUE, SECONDARY, FULLTEXT, SPATIAL and names in backticks, "
        "as --skip-indexes=FULLTEXT,`idx_title`. The PRIMARY KEY, and an index on the AUTO_INCREMENT column, are kept. "
        "By default, it imports the indexes",
        NULL},
    {"no-data", 0, 0, G_OPTION_ARG_NONE, &no_data,
        "Do not dump or import table data", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionEntry statement_entries[] = {
    {"rows", 'r', 0, G_OPTION_ARG_INT, &rows,
        "Split the INSERT statement into this many rows.", NULL},
    {"insert-ignore", 0, 0, G_OPTION_ARG_NONE, &insert_ignore,
        "Restore rows with INSERT IGNORE and LOAD DATA ... IGNORE, so rows whose key is already in the table are skipped. Statements dumped with REPLACE or INSERT IGNORE are not changed", NULL},
    {"queries-per-transaction", 'q', 0, G_OPTION_ARG_INT, &commit_count,
        "Number of queries per transaction, default 1000. 0 or 1 restores in autocommit mode, so --max-transaction-size and the transaction replay of --retry-count do not apply", NULL},
    {"max-statement-size", 0, 0, G_OPTION_ARG_INT, &max_statement_size,
        "Informs what is the max statement size. Currently not being used.", NULL},
    {"max-transaction-size", 0, 0, G_OPTION_ARG_INT, &max_transaction_size,
        "Max size of a transaction in megabytes: it is committed before a statement that would exceed it, or after --queries-per-transaction statements. It is also the memory kept per connection to replay a transaction rolled back by the server. Lowered to group_replication_transaction_size_limit or wsrep_max_ws_size when smaller. Default 64", NULL},
    {"append-if-not-exist", 0, 0, G_OPTION_ARG_NONE, &append_if_not_exist,
        "Appends IF NOT EXISTS to the create table statements. This will be removed when https://bugs.mysql.com/bug.php?id=103791 has been implemented", NULL},
    {"set-names", 0, 0, G_OPTION_ARG_STRING, &set_names_in_conn_by_default,
        "Sets the names, use it at your own risk, default binary", NULL},
    {"skip-definer", 0, 0, G_OPTION_ARG_NONE, &skip_definer,
        "Removes DEFINER from the CREATE statement. By default, statements are not modified", NULL},
    {"replace-definer", 0, 0, G_OPTION_ARG_STRING, &replace_definer,
        "Replaces the user in the DEFINER by the new string. By default, statements are not modified", NULL},
    {"ignore-set", 0, 0, G_OPTION_ARG_CALLBACK, &arguments_callback,
        "List of session variables that are not set on the connections, from the defaults and [myloader_session_variables], "
        "and whose SET statements of the files are skipped",
        NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static gboolean apply_no_schema(const gchar *value, GError **error)
{
  (void)value;
  (void)error;
  no_schemas = TRUE;
  return TRUE;
}

// Options removed since v1.0 that are still accepted with a warning (#2282)
static const struct removed_option removed_options[] = {
    {"no-schema", 0, FALSE, "v1.0.1", "--no-schemas", &apply_no_schema},
    {NULL, 0, FALSE, NULL, NULL, NULL}};

GOptionContext *load_contex_entries()
{
  GOptionContext *context = g_option_context_new("multi-threaded MySQL loader");
  GOptionGroup   *main_group =
      g_option_group_new("main", "Main Options", "Main Options", NULL, NULL);

  g_option_group_add_entries(main_group, first_common_entries);
  g_option_group_add_entries(main_group, entries);
  g_option_group_add_entries(main_group, common_entries);

  load_connection_entries(context);

  GOptionGroup *filter_group = load_regex_entries(context);
  g_option_group_add_entries(filter_group, filter_entries);
  g_option_group_add_entries(filter_group, common_filter_entries);

  GOptionGroup *pmm_group = g_option_group_new("pmm", "PMM Options", "PMM Options", NULL, NULL);
  g_option_group_add_entries(pmm_group, pmm_entries);
  g_option_context_add_group(context, pmm_group);

  GOptionGroup *execution_group = g_option_group_new("execution", "Execution Options", "Execution Options", NULL, NULL);
  g_option_group_add_entries(execution_group, execution_entries);
  g_option_context_add_group(context, execution_group);

  GOptionGroup *threads_group = g_option_group_new("threads", "Threads Options", "Threads Options", NULL, NULL);
  g_option_group_add_entries(threads_group, threads_entries);
  g_option_context_add_group(context, threads_group);

  GOptionGroup *statement_group = g_option_group_new("statement", "Statement Options", "Statement Options", NULL, NULL);
  g_option_group_add_entries(statement_group, statement_entries);
  g_option_context_add_group(context, statement_group);

  GOptionGroup *checksum_group = g_option_group_new("checksum", "Checksum Options", "Checksum Options", NULL, NULL);
  g_option_group_add_entries(checksum_group, common_checksum_entries);
  g_option_context_add_group(context, checksum_group);

  GOptionGroup *load_from_metadata_group = g_option_group_new("load_from_metadata", "Load from metadata Options", "Load from metadata Options", NULL, NULL);
  g_option_group_add_entries(load_from_metadata_group, load_from_metadata_entries);
  g_option_context_add_group(context, load_from_metadata_group);

  add_removed_option_entries(context, removed_options);

  g_option_context_set_help_enabled(context, FALSE);

  g_option_context_set_main_group(context, main_group);

  return context;
}
