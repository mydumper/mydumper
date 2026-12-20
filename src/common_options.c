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

    Authors:        Andrew Hutchings, MariaDB Foundation (andrew at mariadb dot org)
*/
#include <gio/gio.h>
#include <glib.h>
#include <glib/gstdio.h>
#include <mysql.h>
#include <string.h>

#include "common.h"

#include "common_options.h"
#include "config.h"

char *defaults_file = NULL;
char *defaults_extra_file = NULL;

gboolean  help = FALSE;
gboolean  strict_config = FALSE;
gboolean  m_print_defaults = FALSE;
gboolean  show_config = FALSE;
GString  *set_session = NULL;
GString  *set_global = NULL;
GString  *set_global_back = NULL;
gchar    *sql_mode = NULL;
MYSQL    *main_connection = NULL;
gboolean  no_schemas = FALSE;
gboolean  no_data = FALSE;
gboolean  dry_run = FALSE;
GKeyFile *key_file = NULL;

gchar *ignore_errors = NULL;

// 0 until check_num_threads(): without --threads it becomes AUTO_THREADS_PERCENT
// of the CPUs, with --threads and no value (or 0) all the CPUs.
guint    num_threads = 0;
gboolean num_threads_set = FALSE;
// mydumper: --threads x:y sets x non-transactional and y transactional threads.
// With a single number both are the same.
guint    num_non_transactional_threads = 0;
gboolean num_non_transactional_threads_set = FALSE;
guint    verbose = 2;
gboolean debug = FALSE;
gboolean program_version = FALSE;
gboolean machine_log_json = FALSE;

gchar *tables_list = NULL;
gchar *tables_skiplist_file = NULL;
gchar *tables_includelist_file = NULL;
char **tables = NULL;

gboolean no_stream = FALSE;
gboolean no_sync = FALSE;

gchar *set_names_in_conn_by_default = NULL;
gchar *set_names_statement = NULL;

gchar       identifier_quote_character = BACKTICK;
const char *identifier_quote_character_str = "`";

gboolean schema_sequence_fix = FALSE;
guint    max_threads_per_table = 0;  // Initialized in check_num_threads()

enum source_control_command source_control_command = TRADITIONAL;

struct replication_settings source_data = {FALSE, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE};
struct replication_settings replica_data = {FALSE, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE};

gchar *throttle_variable = NULL;
guint  throttle_value = 0;

gchar *server_version_arg = NULL;

GList *optimize_key_engines = NULL;

void parse_source_replica_options(const gchar *value, struct replication_settings *rep_set)
{
  // -1: servers without binary log, like ClickHouse. The other values
  // clear it, so the last one given wins
  rep_set->skip_position = value && !strcmp(value, "-1");
  if (rep_set->skip_position)
  {
    rep_set->enabled = FALSE;
    return;
  }
  rep_set->enabled = TRUE;
  if (value)
  {
    gchar **lp = g_strsplit(value, ",", 0);
    if (g_strv_length(lp) == 1)
    {
      guint64 _source_data;
      if (g_ascii_string_to_unsigned(value, 10, 0, 256, &_source_data, NULL))
      {
        rep_set->exec_reset_replica = ((_source_data) & (1 << (0))) > 0;
        rep_set->exec_change_source = ((_source_data) & (1 << (1))) > 0;
        rep_set->exec_start_replica = ((_source_data) & (1 << (2))) > 0;
        rep_set->source_ssl = ((_source_data) & (1 << (3))) > 0;
        rep_set->auto_position = ((_source_data) & (1 << (4))) > 0;
        rep_set->exec_start_replica_until = ((_source_data) & (1 << (5))) > 0;
        return;
      }
    }
    rep_set->exec_reset_replica = g_strv_contains((const char *const *)lp, "exec_reset_replica");
    rep_set->exec_change_source = g_strv_contains((const char *const *)lp, "exec_change_source");
    rep_set->exec_start_replica = g_strv_contains((const char *const *)lp, "exec_start_replica");
    rep_set->source_ssl = g_strv_contains((const char *const *)lp, "enable_ssl");
    rep_set->auto_position = g_strv_contains((const char *const *)lp, "use_auto_position");
    rep_set->exec_start_replica_until = g_strv_contains((const char *const *)lp, "exec_start_replica_until");
    g_strfreev(lp);
  }
}

GList *build_list_from_replica_options(struct replication_settings *rep_set)
{
  GList *source_data_list = NULL;
  if (rep_set->exec_reset_replica)
    source_data_list = g_list_append(source_data_list, g_strdup("exec_reset_replica"));
  if (rep_set->exec_change_source)
    source_data_list = g_list_append(source_data_list, g_strdup("exec_change_source"));
  if (rep_set->exec_start_replica)
    source_data_list = g_list_append(source_data_list, g_strdup("exec_start_replica"));
  if (rep_set->source_ssl)
    source_data_list = g_list_append(source_data_list, g_strdup("enable_ssl"));
  if (rep_set->auto_position)
    source_data_list = g_list_append(source_data_list, g_strdup("use_auto_position"));
  if (rep_set->exec_start_replica_until)
    source_data_list = g_list_append(source_data_list, g_strdup("exec_start_replica_until"));
  return source_data_list;
}

gboolean common_arguments_callback(const gchar *option_name, const gchar *value, gpointer data, GError **error)
{
  *error = NULL;
  (void)data;
  if (!strcmp(option_name, "--threads") || !strcmp(option_name, "-t"))
  {
    num_threads_set = TRUE;
    if (value == NULL || *value == '\0')
    {
      // --threads without value: use all the CPUs, same as --threads 0
      num_threads = 0;
      num_non_transactional_threads_set = FALSE;
      return TRUE;
    }
    gchar  **split = g_strsplit(value, ":", 0);
    guint    len = g_strv_length(split);
    gchar   *end = NULL;
    gboolean ok = len == 1 || len == 2;
    guint64  values[2] = {0, 0};
    for (guint i = 0; ok && i < len; i++)
    {
      values[i] = g_ascii_strtoull(split[i], &end, 10);
      ok = strlen(split[i]) > 0 && *end == '\0' && values[i] <= G_MAXUINT;
    }
    g_strfreev(split);
    if (!ok)
    {
      g_set_error(error, G_OPTION_ERROR, G_OPTION_ERROR_BAD_VALUE,
          "Invalid value for --threads: %s. Use a number, or <non-transactional>:<transactional>", value);
      return FALSE;
    }
    if (len == 2)
    {
      num_non_transactional_threads = (guint)values[0];
      num_threads = (guint)values[1];
      num_non_transactional_threads_set = TRUE;
    }
    else
    {
      num_threads = (guint)values[0];
      num_non_transactional_threads_set = FALSE;
    }
    return TRUE;
  }
  if (!strcmp(option_name, "--throttle"))
  {
    if (value)
    {
      gchar **tp;
      gchar **tq = g_strsplit(value, ":", 2);
      if (tq[1])
      {
        throttle_max_usleep_limit = atoi(tq[0]);
        tp = g_strsplit(tq[1], "=", 2);
      }
      else
      {
        tp = g_strsplit(value, "=", 2);
      }
      guint len = g_strv_length(tp);
      if (len > 2)
      {
        m_error("Error parsing --throttle with: %s. You should use for instance 20:Threads_running=10, where 20 indicates the microseconds waiting, then the variable and max allowed value to start throttling", value);
      }
      if (len > 1)
      {
        throttle_variable = g_strdup(tp[0]);
        throttle_value = atoi(tp[1]);
      }
      else
      {
        throttle_variable = g_strdup("Threads_running");
        throttle_value = atoi(tp[0]);
      }
      g_strfreev(tq);
      g_strfreev(tp);
    }
    else
    {
      throttle_variable = g_strdup("Threads_running");
      throttle_value = 4;
    }
    return TRUE;
  }
  else if (!strcmp(option_name, "--optimize-keys-engines"))
  {
    if (value)
    {
      optimize_key_engines = m_glistsplit(value);
      return TRUE;
    }
  }
  else if (!strcmp(option_name, "--source-control-command"))
  {
    if (!strcasecmp(value, "TRADITIONAL"))
    {
      source_control_command = TRADITIONAL;
      return TRUE;
    }
    if (!strcasecmp(value, "AWS"))
    {
      source_control_command = AWS;
      return TRUE;
    }
  }
  else if (!strcmp(option_name, "--ignore-errors"))
  {
    guint   n = 0;
    gchar **tmp_ignore_errors_list = g_strsplit(value == NULL ? "ALL" : value, ",", 0);
    if (ignore_errors_set == NULL)
    {
      ignore_errors_set = g_hash_table_new(g_direct_hash, g_direct_equal);
    }
    for (; tmp_ignore_errors_list[n] != NULL; n++)
    {
      gchar  *item = g_strstrip(tmp_ignore_errors_list[n]);
      guint64 error_code = 0;
      if (*item == '\0')
        continue;
      if (!g_ascii_strcasecmp(item, "ALL"))
        error_code = 0;
      else if (!g_ascii_string_to_unsigned(item, 10, 0, G_MAXINT, &error_code, NULL))
      {
        g_set_error(error, G_OPTION_ERROR, G_OPTION_ERROR_BAD_VALUE,
            "--ignore-errors: '%s' is not an error number nor ALL", item);
        g_strfreev(tmp_ignore_errors_list);
        return FALSE;
      }
      // No value, ALL and 0 ignore every server error: they are kept as 0 in the list.
      if (error_code == 0)
        ignore_all_errors = TRUE;
      else
        g_hash_table_add(ignore_errors_set, GINT_TO_POINTER((gint)error_code));
      ignore_errors_list = g_list_append(ignore_errors_list, GINT_TO_POINTER((gint)error_code));
    }
    g_strfreev(tmp_ignore_errors_list);
    return TRUE;
  }
  else if (!strcmp(option_name, "--ignore-set"))
  {
    add_to_ignore_set_list(value);
    return TRUE;
  }
  else if (!strcmp(option_name, "--source-data"))
  {
    parse_source_replica_options(value, &source_data);
    return TRUE;
  }
  else if (!strcmp(option_name, "--replica-data"))
  {
    parse_source_replica_options(value, &replica_data);
    return TRUE;
  }
  return FALSE;
}

GOptionEntry first_common_entries[] = {
    {"help", '?', 0, G_OPTION_ARG_NONE, &help,
        "Show help options", NULL},
    {"print-defaults", 0, 0, G_OPTION_ARG_NONE, &m_print_defaults,
        "Reads configuration file and print the program argument list and exit", NULL},
    {"show-config", 0, 0, G_OPTION_ARG_NONE, &show_config,
        "Reads config files, connects to the database, loads proper section from config and print the program argument list and exit", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

GOptionEntry common_entries[] = {
    {"source-data", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &common_arguments_callback,
        "It will include the options in the metadata file, to allow myloader to establish replication. "
        "-1: the source position is neither read nor written, for servers without binary log",
        NULL},
    {"threads", 't', G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &common_arguments_callback,
        "Number of threads to use. Without value or 0 means to use the number of CPUs. "
        "Default: 80% of the CPUs, Minimum: 2. "
        "mydumper also accepts <non-transactional>:<transactional>, the threads that lock and dump the non-transactional tables "
        "when --trx-tables is not used and the threads that dump the rest. A single number is used for both",
        NULL},
    {"version", 'V', 0, G_OPTION_ARG_NONE, &program_version,
        "Show the program version and exit", NULL},
    {"verbose", 'v', 0, G_OPTION_ARG_INT, &verbose,
        "Verbosity of output, 0 = silent, 1 = errors, 2 = warnings, 3 = info, 4 = verbose info (debug messages need --debug), default 2", NULL},
    {"debug", 0, 0, G_OPTION_ARG_NONE, &debug,
        "Turn on debugging output, sets --verbose 4",
        NULL},
    {"machine-log-json", 0, 0, G_OPTION_ARG_NONE, &machine_log_json,
        "Emit runtime logs as JSON lines for machine consumption", NULL},
    {"ignore-errors", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &common_arguments_callback,
        "Not increment error count and Warning instead of Critical in case of any of the comma-separated error number list. "
        "Without a value, or with ALL or 0, it ignores every server error (not lost connections, nor transactions that myloader replays); "
        "the number of ignored errors is reported at the end",
        NULL},
    {"defaults-file", 0, 0, G_OPTION_ARG_FILENAME, &defaults_file,
        "Use a specific defaults file. Default: " DEFAULTS_FILE, NULL},
    {"defaults-extra-file", 0, 0, G_OPTION_ARG_FILENAME, &defaults_extra_file,
        "Use an additional defaults file. This is loaded after --defaults-file, replacing previous defined values", NULL},
    {"strict-config", 0, 0, G_OPTION_ARG_NONE, &strict_config,
        "Fail, instead of warning or ignoring, when --defaults-file or --defaults-extra-file cannot be loaded, "
        "has an unknown option or a value for an option that takes none",
        NULL},
    {"source-control-command", 0, 0, G_OPTION_ARG_CALLBACK, &common_arguments_callback,
        "Instruct the proper commands to execute depending where are configuring the replication. Options: TRADITIONAL, AWS", NULL},
    {"optimize-keys-engines", 0, 0, G_OPTION_ARG_CALLBACK, &common_arguments_callback,
        "List of engines that will be used to split the create table statement into multiple stages if possible. Default: InnoDB,ROCKSDB", NULL},
    {"server-version", 0, 0, G_OPTION_ARG_STRING, &server_version_arg,
        "Set the server version avoid automatic detection", NULL},
    {"dry-run", 0, 0, G_OPTION_ARG_NONE, &dry_run,
        "In dry-run mode, it skips the connection to the database and the execution of any query", NULL},
    {"throttle", 0, G_OPTION_FLAG_OPTIONAL_ARG, G_OPTION_ARG_CALLBACK, &common_arguments_callback,
        "Expects a string like 20:Threads_running=10, where 20 indicates the microseconds waiting, then the variable and max allowed value to start throttling. It will check the SHOW GLOBAL STATUS and if it is higher, it will increase the sleep time between SELECT. "
        "If option is used without parameters it will use Threads_running and the amount of threads",
        NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

GOptionEntry common_filter_entries[] = {
    {"omit-from-file", 'O', 0, G_OPTION_ARG_STRING, &tables_skiplist_file,
        "File containing a list of database.table entries to skip, one per line "
        "(skips before applying regex option)",
        NULL},
    {"include-from-file", 0, 0, G_OPTION_ARG_STRING, &tables_includelist_file,
        "File containing a list of database.table entries to include, one per line.", NULL},
    {"tables-list", 'T', 0, G_OPTION_ARG_STRING, &tables_list,
        "Comma delimited table list to dump (does not exclude regex option). "
        "Table name must include database name. For instance: test.t1,test.t2",
        NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

GOptionEntry pmm_entries[] = {
    {"pmm-path", 0, 0, G_OPTION_ARG_STRING, &pmm_path,
        "which default value will be /usr/local/percona/pmm2/collectors/textfile-collector/high-resolution", NULL},
    {"pmm-resolution", 0, 0, G_OPTION_ARG_STRING, &pmm_resolution,
        "which default will be high", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

// Names of the removed options already warned about, and the warnings that
// print_removed_option_warnings() has not printed yet. An option given on the
// command line and in a config file warns once.
static GHashTable *removed_options_warned = NULL;
static GPtrArray  *removed_options_warnings = NULL;

static const struct removed_option *find_removed_option(const struct removed_option *options, const gchar *option_name)
{
  for (; options->long_name != NULL; options++)
  {
    if (g_str_has_prefix(option_name, "--") && !g_strcmp0(option_name + 2, options->long_name))
      return options;
    if (options->short_name != 0 && option_name[0] == '-' && option_name[1] == options->short_name && option_name[2] == '\0')
      return options;
  }
  return NULL;
}

static gboolean removed_option_callback(const gchar *option_name, const gchar *value, gpointer data, GError **error)
{
  const struct removed_option *option = find_removed_option(data, option_name);
  g_assert(option != NULL);
  if (option->apply != NULL && !option->apply(value, error))
    return FALSE;
  if (removed_options_warned == NULL)
  {
    removed_options_warned = g_hash_table_new(g_str_hash, g_str_equal);
    removed_options_warnings = g_ptr_array_new_with_free_func(g_free);
  }
  if (!g_hash_table_add(removed_options_warned, (gpointer)option->long_name))
    return TRUE;
  if (option->apply != NULL)
    g_ptr_array_add(removed_options_warnings, g_strdup_printf("--%s was removed in %s and is deprecated: it is applied as %s, use that instead", option->long_name, option->removed_in, option->hint));
  else if (option->hint != NULL)
    g_ptr_array_add(removed_options_warnings, g_strdup_printf("--%s was removed in %s and is ignored; %s", option->long_name, option->removed_in, option->hint));
  else
    g_ptr_array_add(removed_options_warnings, g_strdup_printf("--%s was removed in %s and is ignored", option->long_name, option->removed_in));
  return TRUE;
}

void add_removed_option_entries(GOptionContext *context, const struct removed_option *options)
{
  guint n = 0;
  while (options[n].long_name != NULL)
    n++;
  // g_option_group_add_entries() copies the entries
  GOptionEntry *entries = g_new0(GOptionEntry, n + 1);
  for (guint i = 0; i < n; i++)
  {
    entries[i].long_name = options[i].long_name;
    entries[i].short_name = options[i].short_name;
    // Not G_OPTION_FLAG_OPTIONAL_ARG: it would take the next argument as its value
    entries[i].flags = G_OPTION_FLAG_HIDDEN | (options[i].takes_value ? 0 : G_OPTION_FLAG_NO_ARG);
    entries[i].arg = G_OPTION_ARG_CALLBACK;
    entries[i].arg_data = (gpointer)&removed_option_callback;
    entries[i].description = "Removed option";
  }
  GOptionGroup *group = g_option_group_new("removed", "Removed Options", "Removed Options", (gpointer)options, NULL);
  g_option_group_add_entries(group, entries);
  g_free(entries);
  g_option_context_add_group(context, group);
}

// Called once the log output (--logfile, --verbose) is set up
void print_removed_option_warnings(void)
{
  if (removed_options_warnings == NULL)
    return;
  for (guint i = 0; i < removed_options_warnings->len; i++)
    g_warning("%s", (gchar *)g_ptr_array_index(removed_options_warnings, i));
  g_ptr_array_set_size(removed_options_warnings, 0);
}
