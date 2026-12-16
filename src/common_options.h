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

    Authors: Andrew Hutchings, MariaDB Foundation (andrew at mariadb dot org)
*/

#ifndef _src_common_options_h
#define _src_common_options_h

#define BACKTICK '`'
#define DOUBLE_QUOTE '"'

enum source_control_command
{
  TRADITIONAL,
  AWS
};

static inline const char *sourcecontrolcommand2str(
    enum source_control_command pm)
{
  switch (pm)
  {
    case TRADITIONAL:
      return "TRADITIONAL";
    case AWS:
      return "AWS";
  }
  g_assert(0);
  return 0;
}

extern char        identifier_quote_character;
extern const char *identifier_quote_character_str;
extern guint       max_threads_per_table;
extern gchar      *set_names_in_conn_by_default;
extern gchar      *set_names_statement;
extern gboolean    no_stream;
extern gboolean    stream;
extern gboolean    no_delete;
extern gchar      *defaults_file;
extern char       *defaults_extra_file;
extern gboolean    strict_config;
extern GKeyFile   *key_file;
extern guint       num_threads;
extern guint       num_non_transactional_threads;
extern gboolean    num_non_transactional_threads_set;
extern gboolean    num_threads_set;
extern MYSQL      *main_connection;
extern GString    *set_global_back;
extern gboolean    no_sync;
extern gchar      *throttle_variable;
extern guint       throttle_value;
extern guint       throttle_time;
extern gchar      *pmm_resolution;
extern gchar      *pmm_path;
extern gboolean    machine_log_json;

extern GOptionEntry common_filter_entries[];
extern GOptionEntry common_connection_entries[];
extern GOptionEntry first_common_entries[];
extern GOptionEntry common_entries[];
extern GOptionEntry pmm_entries[];
extern GOptionEntry common_checksum_entries[];

struct replication_settings
{
  gboolean enabled;
  gboolean exec_start_replica;
  gboolean exec_reset_replica;
  gboolean exec_change_source;
  gboolean auto_position;
  gboolean source_ssl;
  gboolean exec_start_replica_until;
};

// An option that was removed or renamed (#2282). It is still accepted, on the
// command line and in the program's section of the config files, hidden from
// --help, and prints one warning. With apply, the option keeps working through
// its replacement, named by hint. Without apply it is ignored, and hint, if
// any, tells what to use instead.
struct removed_option
{
  const gchar *long_name;
  gchar        short_name;  // 0 when it had none, or when it is used by another option now
  gboolean     takes_value;
  const gchar *removed_in;
  const gchar *hint;
  gboolean (*apply)(const gchar *value, GError **error);
};

void add_removed_option_entries(GOptionContext *context, const struct removed_option *options);
void print_removed_option_warnings(void);

// g_option_group_add_entries() that also records the entries, for
// find_option_entry(): use it to add every option of the programs.
void                m_option_group_add_entries(GOptionGroup *group, const GOptionEntry *entries);
const GOptionEntry *find_option_entry(const gchar *long_name);
#endif

gboolean common_arguments_callback(const gchar *option_name, const gchar *value, gpointer data, GError **error);
GList   *build_list_from_replica_options(struct replication_settings *rep_set);
