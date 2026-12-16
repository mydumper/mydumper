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
#include <unistd.h>
#define PCRE2_CODE_UNIT_WIDTH 8
#include <pcre2.h>
#include <stdarg.h>

#include "common.h"

#include "common_options.h"
#include "config.h"
#include "connection.h"
#include "regex.h"
#include "server_detect.h"
#include "tables_includelist.h"
#include "tables_skiplist.h"
#include "logging.h"

extern gboolean help;
extern gboolean dry_run;
extern gchar   *server_version_arg;
extern gboolean program_version;
extern guint    verbose;

gchar *pwd = NULL;

guint           optimize_keys_batchsize = 0;
guint           errors = 0;
GList          *ignore_errors_list = NULL;
GHashTable     *ignore_errors_set = NULL;
GAsyncQueue    *stream_queue = NULL;
gboolean        use_defer = FALSE;
gboolean        check_row_count = FALSE;
extern gboolean dry_run;
extern GList   *optimize_key_engines;
guint           throttle_time = 0;
guint           throttle_max_usleep_limit = 60000000;

gchar *set_names_in_conn_for_sct = NULL, *set_names_in_file_for_sct = NULL, *set_names_in_file_by_default = NULL;

gchar *get_zstd_cmd()
{
  return g_find_program_in_path("zstd");
}

gchar *get_gzip_cmd()
{
  return g_find_program_in_path("gzip");
}

GHashTable *initialize_hash_of_session_variables()
{
  GHashTable *set_session_hash = g_hash_table_new(g_str_hash, g_str_equal);
  if (is_mysql_like())
  {
    set_session_hash_insert(set_session_hash, "WAIT_TIMEOUT", g_strdup("2147483"));
    set_session_hash_insert(set_session_hash, "NET_WRITE_TIMEOUT", g_strdup("2147483"));
  }
  return set_session_hash;
}

void initialize_set_names()
{
  if (!set_names_in_conn_by_default)
    set_names_in_conn_by_default = g_strdup(BINARY_CHARSET);

  if (!set_names_in_conn_for_sct)
    set_names_in_conn_for_sct = g_strdup(AUTO_CHARSET);

  if (!set_names_in_file_by_default)
    set_names_in_file_by_default = g_strdup(BINARY_CHARSET);

  if (!set_names_in_file_for_sct)
    set_names_in_file_for_sct = set_names_in_file_by_default;
}

gchar *set_names_statement_template(gchar *_set_names)
{
  return g_strdup_printf("/*!40101 SET NAMES %s*/", _set_names);
}

void free_set_names()
{
  g_free(set_names_in_conn_by_default);
  set_names_in_conn_by_default = NULL;
  g_free(set_names_statement);
}

static void append_config_file_line(GString *new_content, const gchar *line, gsize line_length)
{
  gsize content_length = line_length, i = 0;
  if (content_length > 0 && line[content_length - 1] == '\r')
    content_length--;
  while (i < content_length && g_ascii_isspace(line[i]))
    i++;
  g_string_append_len(new_content, line, content_length);
  if (i < content_length && line[i] != '#' && line[i] != '[' && !memchr(line + i, '=', content_length - i))
    g_string_append(new_content, "= 1");
  g_string_append_len(new_content, line + content_length, line_length - content_length);
}

GKeyFile *load_config_file(gchar *config_file)
{
  GError   *error = NULL;
  GKeyFile *kf = g_key_file_new();
  gchar    *contents = NULL;
  gsize     length = 0;
  // Loads the config_file
  if (!g_file_get_contents(config_file, &contents, &length, &error))
  {
    g_error("Error while loading config file %s: %s", config_file, error->message);
  }
  GString     *new_content = g_string_sized_new(length);
  const gchar *cursor = contents, *contents_end = contents + length;
  while (cursor < contents_end)
  {
    const gchar *line_end = memchr(cursor, '\n', contents_end - cursor);
    append_config_file_line(new_content, cursor, (line_end ? line_end : contents_end) - cursor);
    if (!line_end)
      break;
    g_string_append_c(new_content, '\n');
    cursor = line_end + 1;
  }

  if (!g_key_file_load_from_data(kf, new_content->str, new_content->len,
          G_KEY_FILE_KEEP_COMMENTS, &error))
  {
    g_warning("Failed to load config file %s: %s", config_file, error->message);
    return NULL;
  }
  return kf;
}

static option_context_factory new_option_context = NULL;

// Parses one config file section as if its keys were command line options.
//
// Each call uses a new GOptionContext. When a parse fails, GLib reverts every
// string option recorded in the context, freeing the strings it allocated, and
// a context records every parse it has run. Parsing a section on the command
// line's context would therefore free strings set by earlier parses, which the
// program may already have freed or replaced: a double free (issue #2302). A
// new context only reverts what this section set.
void parse_key_file_group(GKeyFile *kf, const gchar *group)
{
  g_assert(new_option_context != NULL);
  gsize   len = 0;
  GError *error = NULL;
  gchar **keys = g_key_file_get_keys(kf, group, &len, &error);
  gsize   i = 0;
  GSList *list = NULL;
  if (error != NULL)
  {
    g_error("Loading configuration on section %s: %s", group, error->message);
  }
  else
  {
    // Transform the key-value pair to parameters option that the parsing will understand
    GString *new_list = g_string_sized_new(50);
    for (i = 0; i < len; i++)
    {
      if (g_strcmp0("host", keys[i]) && g_strcmp0("user", keys[i]) && g_strcmp0("password", keys[i]))
      {
        list = g_slist_append(list, g_strdup_printf("--%s", keys[i]));
        g_string_append_printf(new_list, "--%s", keys[i]);
        gchar *value = g_strdup(g_key_file_get_value(kf, group, keys[i], &error));
        if (value != NULL)
          list = g_slist_append(list, g_strdup(value));
      }
    }
    gint    slen = g_slist_length(list) + 2;
    gchar **gclist = g_new0(gchar *, slen);
    GSList *ilist = list;
    gint    j = 0;
    gclist[j] = g_strdup(group);
    for (j = 1; j < slen - 1; j++)
    {
      gclist[j] = g_strdup(ilist->data);
      ilist = ilist->next;
    }
    gclist[j] = NULL;
    GOptionContext *context = new_option_context();
    g_option_context_set_ignore_unknown_options(context, TRUE);
    // Second parse over the options
    if (!g_option_context_parse_strv(context, &gclist, &error))
    {
      m_critical("option parsing failed: %s, try --help\n", error->message);
    }
    else
    {
      trace("Config file loaded");
    }
    g_option_context_free(context);
    //    g_slist_free(list);
    g_strfreev(gclist);
  }
  g_strfreev(keys);
}

void load_hash_from_key_file(GKeyFile *kf, GHashTable *set_session_hash, const gchar *group_variables)
{
  guint   i = 0;
  GError *error = NULL;
  gchar  *value = NULL;
  gsize   len = 0;
  gchar **keys = g_key_file_get_keys(kf, group_variables, &len, &error);
  for (i = 0; i < len; i++)
  {
    value = g_key_file_get_value(kf, group_variables, keys[i], &error);
    if (!error)
    {
      set_session_hash_insert(set_session_hash, keys[i], g_strdup(value));
    }
  }
  g_strfreev(keys);
}

// struct function_pointer * init_function_pointer(gchar *value);
void load_per_table_info_from_key_file(GKeyFile *kf, GHashTable *cpt, struct function_pointer *init_function_pointer(gchar *))
{
  gsize       len = 0, len2 = 0;
  gchar     **groups = g_key_file_get_groups(kf, &len);
  GHashTable *ht = NULL;
  GError     *error = NULL;
  guint       i = 0, j = 0;
  gchar      *value = NULL;
  gchar     **keys = NULL;
  GHashTable *local_cpt = NULL;
  for (i = 0; i < len; i++)
  {
    if (g_str_has_prefix(groups[i], "`") && g_strstr_len(groups[i], strlen(groups[i]), "`.`") && g_str_has_suffix(groups[i], "`"))
    {
      ht = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
      keys = g_key_file_get_keys(kf, groups[i], &len2, &error);
      for (j = 0; j < len2; j++)
      {
        trace("Reviewing %s in %s", keys[j], groups[i]);
        if (keys[j][0] == '`' && g_strstr_len(keys[j] + 1, -1, "`"))
        {  // && keys[j][strlen(keys[j])-1]=='`'){
          // keys contains a masquerade column
          if (init_function_pointer)
          {
            value = g_key_file_get_value(kf, groups[i], keys[j], &error);
            struct function_pointer *fp = init_function_pointer(value);
            gchar                   *column_key = g_strndup(keys[j] + 1, g_strstr_len(keys[j] + 1, -1, "`") - keys[j] - 1);
            GList                   *column_key_list = g_hash_table_lookup(ht, column_key);
            column_key_list = g_list_append(column_key_list, fp);
            trace("Inserting function into %s in %s", groups[i], column_key);
            g_hash_table_insert(ht, column_key, column_key_list);
          }
        }
        else
        {
          if ((g_strcmp0(keys[j], WHERE) == 0) ||
              (g_strcmp0(keys[j], LIMIT) == 0) ||
              (g_strcmp0(keys[j], NUM_THREADS) == 0) ||
              (g_strcmp0(keys[j], COLUMNS_ON_SELECT) == 0) ||
              (g_strcmp0(keys[j], COLUMNS_ON_INSERT) == 0) ||
              (g_strcmp0(keys[j], OBJECT_TO_EXPORT) == 0) ||
              (g_strcmp0(keys[j], OBJECT_TO_IMPORT) == 0) ||
              (g_strcmp0(keys[j], ENGINE) == 0) ||
              (g_strcmp0(keys[j], ROWS) == 0))
          {
            value = g_key_file_get_value(kf, groups[i], keys[j], &error);
            local_cpt = g_hash_table_lookup(cpt, keys[j]);
            if (!local_cpt)
            {
              local_cpt = g_hash_table_new(g_str_hash, g_str_equal);
              g_hash_table_insert(cpt, g_strdup(keys[j]), local_cpt);
            }
            g_hash_table_insert(local_cpt, g_strdup(groups[i]), g_strdup(value));
          }
          if (g_str_has_prefix(keys[j], COLUMNS_ON_SELECT_REPLACE))
          {
            GHashTable *column_replace_hash = NULL;
            if (g_strcmp0(keys[j], COLUMNS_ON_SELECT_REPLACE) == 0)
            {
              value = g_key_file_get_value(kf, groups[i], keys[j], &error);
              gchar **value_list = g_strsplit(value, ",`", 0);
              guint   ii = 0;

              local_cpt = g_hash_table_lookup(cpt, COLUMNS_ON_SELECT_REPLACE);
              if (local_cpt)
              {
                column_replace_hash = g_hash_table_lookup(local_cpt, groups[i]);
                if (!column_replace_hash)
                  column_replace_hash = g_hash_table_new(g_str_hash, g_str_equal);
              }
              else
                column_replace_hash = g_hash_table_new(g_str_hash, g_str_equal);

              for (ii = 0; ii < g_strv_length(value_list); ii++)
              {
                gchar **kv = g_strsplit(value_list[ii], ":", 2);
                if (ii > 0)
                  g_hash_table_insert(column_replace_hash, g_strdup_printf("%c%s", '`', kv[0]), g_strdup(kv[1]));
                else
                  g_hash_table_insert(column_replace_hash, g_strdup(kv[0]), g_strdup(kv[1]));
                g_strfreev(kv);
              }
              local_cpt = g_hash_table_lookup(cpt, keys[j]);
              if (!local_cpt)
              {
                local_cpt = g_hash_table_new(g_str_hash, g_str_equal);
                g_hash_table_insert(cpt, g_strdup(keys[j]), local_cpt);
              }
              g_hash_table_insert(local_cpt, g_strdup(groups[i]), column_replace_hash);
              g_strfreev(value_list);
            }
            else
            {
              if (keys[j][25] == '_' && keys[j][26] == '`' && keys[j][strlen(keys[j]) - 1] == '`')
              {
                local_cpt = g_hash_table_lookup(cpt, COLUMNS_ON_SELECT_REPLACE);
                if (local_cpt)
                {
                  column_replace_hash = g_hash_table_lookup(local_cpt, groups[i]);
                  if (!column_replace_hash)
                    column_replace_hash = g_hash_table_new(g_str_hash, g_str_equal);
                }
                else
                  column_replace_hash = g_hash_table_new(g_str_hash, g_str_equal);
                value = g_key_file_get_value(kf, groups[i], keys[j], &error);
                g_hash_table_insert(column_replace_hash, g_strdup(&(keys[j][26])), g_strdup(value));

                local_cpt = g_hash_table_lookup(cpt, COLUMNS_ON_SELECT_REPLACE);
                if (!local_cpt)
                {
                  local_cpt = g_hash_table_new(g_str_hash, g_str_equal);
                  g_hash_table_insert(cpt, g_strdup(COLUMNS_ON_SELECT_REPLACE), local_cpt);
                }
                g_hash_table_insert(local_cpt, g_strdup(groups[i]), column_replace_hash);
              }
            }
          }

          if (g_strcmp0(keys[j], PARTITION_REGEX) == 0)
          {
            value = g_key_file_get_value(kf, groups[i], keys[j], &error);
            pcre2_code *r = NULL;
            init_regex(&r, value);
            local_cpt = g_hash_table_lookup(cpt, keys[j]);
            if (!local_cpt)
            {
              local_cpt = g_hash_table_new(g_str_hash, g_str_equal);
              g_hash_table_insert(cpt, g_strdup(keys[j]), local_cpt);
            }
            g_hash_table_insert(local_cpt, g_strdup(groups[i]), r);
          }

          if ((g_strcmp0(keys[j], SKIP_INDEX_CHECKSUMS) == 0) ||
              (g_strcmp0(keys[j], SKIP_DATABASE_CHECKSUMS) == 0) ||
              (g_strcmp0(keys[j], SKIP_VIEW_CHECKSUMS) == 0) ||
              (g_strcmp0(keys[j], SKIP_TABLE_CHECKSUMS) == 0) ||
              (g_strcmp0(keys[j], SKIP_INDEX_CHECKSUMS) == 0) ||
              (g_strcmp0(keys[j], SKIP_DATA_CHECKSUMS) == 0) ||
              (g_strcmp0(keys[j], SKIP_TRIGGER_CHECKSUMS) == 0) ||
              (g_strcmp0(keys[j], SKIP_ROUTINE_CHECKSUMS) == 0) ||
              (g_strcmp0(keys[j], SKIP_EVENT_CHECKSUMS) == 0))
          {
            value = g_key_file_get_value(kf, groups[i], keys[j], &error);

            local_cpt = g_hash_table_lookup(cpt, keys[j]);
            if (!local_cpt)
            {
              local_cpt = g_hash_table_new(g_str_hash, g_str_equal);
              g_hash_table_insert(cpt, g_strdup(keys[j]), local_cpt);
            }
            g_hash_table_insert(local_cpt, g_strdup(groups[i]), GINT_TO_POINTER(g_ascii_strtoull(value, NULL, 10) != 0));
          }

          if ((g_strcmp0(keys[j], SKIP_CREATE_TABLE) == 0) ||
              (g_strcmp0(keys[j], SKIP_CREATE_VIEW) == 0) ||
              (g_strcmp0(keys[j], SKIP_TRIGGERS) == 0) ||
              (g_strcmp0(keys[j], SKIP_INDEXES) == 0) ||
              (g_strcmp0(keys[j], SKIP_CONSTRAINTS) == 0) ||
              (g_strcmp0(keys[j], NO_DATA) == 0) ||
              (g_strcmp0(keys[j], SPLIT_PARTITIONS) == 0))
          {
            GError  *bool_error = NULL;
            gboolean b = g_key_file_get_boolean(kf, groups[i], keys[j], &bool_error);
            if (bool_error)
              m_critical("%s in [%s] accepts 1, 0, true or false: %s", keys[j], groups[i], bool_error->message);
            local_cpt = g_hash_table_lookup(cpt, keys[j]);
            if (!local_cpt)
            {
              local_cpt = g_hash_table_new(g_str_hash, g_str_equal);
              g_hash_table_insert(cpt, g_strdup(keys[j]), local_cpt);
            }
            g_hash_table_insert(local_cpt, g_strdup(groups[i]), b ? PER_TABLE_TRUE : PER_TABLE_FALSE);
          }
        }
      }
      local_cpt = g_hash_table_lookup(cpt, ANONYMIZED_FUNCTION);
      if (!local_cpt)
      {
        local_cpt = g_hash_table_new(g_str_hash, g_str_equal);
        g_hash_table_insert(cpt, g_strdup(ANONYMIZED_FUNCTION), local_cpt);
      }
      g_hash_table_insert(local_cpt, g_strdup(groups[i]), ht);
    }
  }
  g_strfreev(groups);
}

void load_hash_of_all_variables_perproduct_from_key_file(GKeyFile *kf, GHashTable *set_session_hash, const gchar *str)
{
  GString *s = g_string_new(str);
  load_hash_from_key_file(kf, set_session_hash, s->str);
  g_string_append_c(s, '_');
  g_string_append(s, g_utf8_strdown(get_product_name(), -1));
  load_hash_from_key_file(kf, set_session_hash, s->str);
  g_string_append_printf(s, "_%d", get_major());
  load_hash_from_key_file(kf, set_session_hash, s->str);
  g_string_append_printf(s, "_%d", get_secondary());
  load_hash_from_key_file(kf, set_session_hash, s->str);
  g_string_append_printf(s, "_%d", get_revision());
  load_hash_from_key_file(kf, set_session_hash, s->str);
}

// This function is like g_key_file_has_group but is case insensitive
gboolean m_key_file_has_group(GKeyFile *kf, const gchar *group_name)
{
  gchar **groups = g_key_file_get_groups(kf, NULL);
  guint   i = 0;
  while (groups[i])
  {
    if (!g_ascii_strcasecmp(groups[i], group_name))
    {
      g_strfreev(groups);
      return TRUE;
    }
    i++;
  }
  g_strfreev(groups);
  return FALSE;
}

void load_options_for_product_from_key_file(GKeyFile *kf, const gchar *app, int major, int secondary, int revision)
{
  GString *group = g_string_sized_new(50);
  g_string_append(group, app);
  g_string_append(group, "_");
  g_string_append(group, g_ascii_strdown(get_product_name(), -1));
  g_message("searching group group %s", group->str);
  if (g_key_file_has_group(kf, group->str))
  {
    g_message("group found %s", group->str);
    parse_key_file_group(kf, group->str);
  }
  g_string_append_printf(group, "_%d", major);
  if (g_key_file_has_group(kf, group->str))
  {
    parse_key_file_group(kf, group->str);
  }
  g_string_append_printf(group, "_%d", secondary);
  if (g_key_file_has_group(kf, group->str))
  {
    parse_key_file_group(kf, group->str);
  }
  g_string_append_printf(group, "_%d", revision);
  if (g_key_file_has_group(kf, group->str))
  {
    parse_key_file_group(kf, group->str);
  }
}

void free_hash_table(GHashTable *hash)
{
  GHashTableIter iter;
  gchar         *lkey;
  g_hash_table_iter_init(&iter, hash);
  gchar *e = NULL;
  while (g_hash_table_iter_next(&iter, (gpointer *)&lkey, (gpointer *)&e))
  {
    g_free(lkey);
    g_free(e);
  }
}

void refresh_set_from_hash(GString *ss, const gchar *kind, GHashTable *set_hash)
{
  GHashTableIter iter;
  gchar         *lkey;
  g_hash_table_iter_init(&iter, set_hash);
  gchar *e = NULL;
  gchar *c = NULL;
  while (g_hash_table_iter_next(&iter, (gpointer *)&lkey, (gpointer *)&e))
  {
    c = g_strstr_len(e, strlen(e), "/*!");
    if (c != NULL)
    {
      c[0] = '\0';
      c++;
      g_string_append_printf(ss, "/%s SET %s %s = %s */;\n", c, kind, lkey, e);
    }
    else
      g_string_append_printf(ss, "SET %s %s = %s ;\n", kind, lkey, e);
  }
}

void set_session_hash_insert(GHashTable *set_session_hash, const gchar *_key, gchar *value)
{
  g_hash_table_insert(set_session_hash, g_utf8_strup(_key, strlen(_key)), value);
}

void refresh_set_session_from_hash(GString *ss, GHashTable *set_session_hash)
{
  g_string_set_size(ss, 0);

  if (!g_hash_table_contains(set_session_hash, "FOREIGN_KEY_CHECKS"))
  {
    set_session_hash_insert(set_session_hash, "FOREIGN_KEY_CHECKS", g_strdup("0"));
  }

  refresh_set_from_hash(ss, "SESSION", set_session_hash);
}

void set_global_rollback_from_hash(GString *ss, GString *sr, GHashTable *set_hash)
{
  GHashTableIter iter;
  gchar         *lkey;
  g_hash_table_iter_init(&iter, set_hash);
  gchar *e = NULL;
  //  gchar *c=NULL;
  if (g_hash_table_size(set_hash) > 0)
  {
    GString *stmp = g_string_new(" INTO");
    g_string_append(ss, "SELECT ");
    g_hash_table_iter_next(&iter, (gpointer *)&lkey, (gpointer *)&e);
    g_string_append_printf(stmp, " @%s", lkey);
    g_string_append_printf(sr, "SET GLOBAL %s = @%s ;\n", lkey, lkey);
    g_string_append_printf(ss, " @@GLOBAL.%s", lkey);
    while (g_hash_table_iter_next(&iter, (gpointer *)&lkey, (gpointer *)&e))
    {
      g_string_append_printf(stmp, ", @%s", lkey);
      g_string_append_printf(sr, "SET GLOBAL %s = @%s ;\n", lkey, lkey);
      g_string_append_printf(ss, ", @@GLOBAL.%s", lkey);
    }
    g_string_append_printf(ss, "%s ;\n", stmp->str);
  }
}

void refresh_set_global_from_hash(GString *ss, GString *sr, GHashTable *set_global_hash)
{
  set_global_rollback_from_hash(ss, sr, set_global_hash);
  refresh_set_from_hash(ss, "GLOBAL", set_global_hash);
}

void free_hash(GHashTable *set_session_hash)
{
  GHashTableIter iter;
  gchar         *lkey;
  g_hash_table_iter_init(&iter, set_session_hash);
  gchar *e = NULL;
  while (g_hash_table_iter_next(&iter, (gpointer *)&lkey, (gpointer *)&e))
  {
    g_free(e);
    g_free(lkey);
  }
}

void execute_gstring(MYSQL *conn, GString *ss)
{
  if (ss != NULL)
  {
    gchar **line = g_strsplit(ss->str, ";\n", -1);
    int     i = 0;
    for (i = 0; i < (int)g_strv_length(line); i++)
    {
      if (strlen(line[i]) > 3)
        if (!m_query_warning(conn, line[i], "Set session failed: %s", line[i]))
          discard_mysql_output(conn);
    }
    g_strfreev(line);
  }
}

int write_file(FILE *file, char *buff, int len)
{
  return write(fileno(file), buff, len);
}

gchar *replace_escaped_strings(gchar *c)
{
  guint i = 0, j = 0;

  while (c[i] != '\0')
  {
    if (c[i] == '\\')
    {
      switch (c[i + 1])
      {
        case 'n':
          c[j] = '\n';
          i = i + 2;
          break;
        case 't':
          c[j] = '\t';
          i = i + 2;
          break;
        case 'r':
          c[j] = '\r';
          i = i + 2;
          break;
        case 'f':
          c[j] = '\f';
          i = i + 2;
          break;
        default:
          c[j] = c[i];
          i++;
      }
    }
    else
    {
      c[j] = c[i];
      i++;
    }
    j++;
  }
  c[j] = c[i];
  return c;
}

void escape_tab_with(gchar *to)
{
  gchar *from = g_strdup(to);
  guint  i = 0, j = 0;
  while (from[i] != '\0')
  {
    if (from[i] == '\t')
    {
      to[j] = '\\';
      j++;
      to[j] = 't';
    }
    else
      to[j] = from[i];
    i++;
    j++;
  }
  to[j] = from[i];
  g_free(from);
  //  return to;
}

gboolean create_dir(char *directory)
{
  if (!help)
  {
    if (g_mkdir(directory, 0750) == -1)
    {
      if (errno != EEXIST)
      {
        m_critical("Unable to create `%s': %s", directory, g_strerror(errno));
      }
      return FALSE;
    }
  }
  return TRUE;
}

gchar *build_tmp_dir_name()
{
  GError *error = NULL;
  return g_dir_make_tmp(NULL, &error);
}

guint strcount(gchar *text)
{
  gchar *t = text;
  guint  i = 0;
  while (t)
  {
    t = g_strstr_len(t + 1, strlen(t), "\n");
    i++;
  }
  return i;
}

gchar *common_build_schema_table_filename(gchar *_directory, char *database, char *table, const char *suffix)
{
  GString *filename = g_string_sized_new(128);
  g_string_append_printf(filename, "%s.%s-%s.sql", database, table, suffix);
  gchar *r = g_build_filename(_directory ? _directory : filename->str, _directory ? filename->str : NULL, NULL);
  g_string_free(filename, TRUE);
  return r;
}

gchar *remove_new_line(gchar *to)
{
  if (to == NULL)
    return to;
  gchar *from = to;
  guint  i = 0, j = 0;
  while (from[j] != '\0')
  {
    if (from[j] != '\n')
    {
      to[i] = from[j];
      i++;
    }
    j++;
  }
  to[i] = from[j];
  return to;
}

gboolean m_remove0(gchar *directory, const gchar *filename)
{
  gchar *path = g_build_filename(directory == NULL ? "" : directory, filename, NULL);
  g_message("Removing file: %s", path);
  if (remove(path) < 0)
  {
    g_warning("Remove failed: %s (%s)", path, strerror(errno));
    return FALSE;
  }
  g_free(path);
  return TRUE;
}

gboolean m_remove(gchar *directory, const gchar *filename)
{
  if (stream && no_delete == FALSE)
  {
    return m_remove0(directory, filename);
  }
  return TRUE;
}

gboolean matchText(const gchar *a, const gchar *b)
{
  guint ai = 0;
  guint bi = 0;
  while (a[ai] != '%' && a[ai] != '\0' && b[bi] != '\0')
  {
    if ((a[ai] == '_') || (a[ai] == b[bi]))
    {
      ai++;
      bi++;
    }
    else if (a[ai] == '\\' && a[ai + 1] == '_' && b[bi] == '_')
    {
      ai += 2;
      bi++;
    }
    else
    {
      return FALSE;
    }
  }
  if (a[ai] == '\0')
  {
    return b[bi] == '\0';
  }
  for (; a[ai] == '%' || a[ai] == '\0'; ai++)
  {
    if (a[ai] == '\0')
    {
      return TRUE;
    }
  }
  for (; b[bi] != '\0'; bi++)
  {
    if (matchText(a + ai, b + bi))
    {
      return TRUE;
    }
  }
  return FALSE;
}

gboolean is_table_in_list(gchar *database, gchar *table, gchar **tl)
{
  gchar   *table_name_lower = g_ascii_strdown(g_strdup_printf("%s.%s", database, table), -1);
  gchar   *tb_lower = NULL;
  gboolean match = FALSE;
  for (guint i = 0; tl[i] != NULL; i++)
  {
    // no need use match text
    if (g_strrstr(tl[i], "%") == NULL && g_strrstr(tl[i], "_") == NULL)
    {
      if (g_ascii_strcasecmp(tl[i], table_name_lower) == 0)
      {
        match = TRUE;
        break;
      }
    }
    else
    {
      tb_lower = g_ascii_strdown(tl[i], -1);
      if (matchText(tb_lower, table_name_lower))
      {
        match = TRUE;
        break;
      }
    }
  }
  g_free(table_name_lower);
  g_free(tb_lower);
  return match;
}

gboolean is_mysql_special_tables(gchar *database, gchar *table)
{
  return g_ascii_strcasecmp(database, "mysql") == 0 &&
         (g_ascii_strcasecmp(table, "general_log") == 0 ||
             g_ascii_strcasecmp(table, "slow_log") == 0 ||
             g_ascii_strcasecmp(table, "innodb_index_stats") == 0 ||
             g_ascii_strcasecmp(table, "innodb_table_stats") == 0);
}

void m_key_file_merge(GKeyFile *b, GKeyFile *a)
{
  gsize   group_len = 0, key_len = 0;
  gchar **group = g_key_file_get_groups(a, &group_len), **_key = NULL;

  guint   g = 0, k = 0;
  GError *error = NULL;
  for (g = 0; g < group_len; g++)
  {
    _key = g_key_file_get_keys(a, group[g], &key_len, &error);
    for (k = 0; k < key_len; k++)
    {
      g_key_file_set_value(b, group[g], _key[k], g_key_file_get_value(a, group[g], _key[k], &error));
    }
  }
}

GList *m_glistsplit(const gchar *str)
{
  gchar **split_str = g_strsplit(str, ",", 0);
  GList  *l = NULL;
  guint   i = 0;
  while (split_str[i])
  {
    l = g_list_prepend(l, split_str[i]);
    i++;
  }
  g_free(split_str);
  return l;
}

// --strict-config (#2361)

// Set by mydumper: tells whether a masking function in a table section exists.
// myloader does not read the masking functions, so it leaves it NULL.
gboolean (*strict_config_masking_function_exists)(const gchar *value) = NULL;

// The products of get_product_name(), lower case, as in the per-product groups
static const gchar *const config_products[] = {"mysql", "percona", "mariadb", "tidb", "clickhouse", "dolt", "rds", "google", "unknown", NULL};

// The keys of a table section that load_per_table_info_from_key_file() reads,
// besides the masked `column` keys and columns_on_select_replace_`column`
static const gchar *const config_table_keys[] = {WHERE, LIMIT, NUM_THREADS, COLUMNS_ON_SELECT, COLUMNS_ON_INSERT,
    OBJECT_TO_EXPORT, OBJECT_TO_IMPORT, ENGINE, ROWS, COLUMNS_ON_SELECT_REPLACE, PARTITION_REGEX,
    SKIP_INDEX_CHECKSUMS, SKIP_DATABASE_CHECKSUMS, SKIP_VIEW_CHECKSUMS, SKIP_TABLE_CHECKSUMS, SKIP_DATA_CHECKSUMS,
    SKIP_TRIGGER_CHECKSUMS, SKIP_ROUTINE_CHECKSUMS, SKIP_EVENT_CHECKSUMS, SKIP_CREATE_TABLE, SKIP_CREATE_VIEW,
    SKIP_TRIGGERS, SKIP_INDEXES, SKIP_CONSTRAINTS, NO_DATA, SPLIT_PARTITIONS, NULL};

static gboolean is_all_digits(const gchar *s)
{
  if (*s == '\0')
    return FALSE;
  for (; *s; s++)
    if (!g_ascii_isdigit(*s))
      return FALSE;
  return TRUE;
}

// TRUE when suffix is empty or _<product>[_<major>[_<secondary>[_<revision>]]],
// the groups that load_options_for_product_from_key_file() and
// load_hash_of_all_variables_perproduct_from_key_file() read
static gboolean is_product_group_suffix(const gchar *suffix)
{
  if (*suffix == '\0')
    return TRUE;
  if (*suffix != '_')
    return FALSE;
  gchar  **parts = g_strsplit(suffix + 1, "_", -1);
  guint    n = g_strv_length(parts);
  gboolean ok = n >= 1 && n <= 4 && g_strv_contains(config_products, parts[0]);
  for (guint i = 1; ok && i < n; i++)
    ok = is_all_digits(parts[i]);
  g_strfreev(parts);
  return ok;
}

// The values that the key of an option without argument can have: the
// pre-processor gives a key without value the value 1. Any other value, 0
// included, is ignored and the option is enabled.
static gboolean is_enabling_value(const gchar *value)
{
  return value[0] == '\0' || !g_strcmp0(value, "1") || !g_ascii_strcasecmp(value, "true") ||
         !g_ascii_strcasecmp(value, "yes") || !g_ascii_strcasecmp(value, "on");
}

static void strict_config_problem(guint *problems, const gchar *config_file, const gchar *fmt, ...) G_GNUC_PRINTF(3, 4);

static void strict_config_problem(guint *problems, const gchar *config_file, const gchar *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  gchar *message = g_strdup_vprintf(fmt, args);
  va_end(args);
  g_warning("--strict-config: %s: %s", config_file, message);
  g_free(message);
  (*problems)++;
}

// Checks a key of a [<program>] or [<program>_<product>...] group of the
// program that is running, as parse_key_file_group() will give it to GLib
static void check_strict_config_option(guint *problems, const gchar *config_file, const gchar *group, const gchar *key, const gchar *value)
{
  if (!g_strcmp0(key, "host") || !g_strcmp0(key, "user") || !g_strcmp0(key, "password"))
    return;
  const GOptionEntry *entry = find_option_entry(key);
  if (entry == NULL)
  {
    strict_config_problem(problems, config_file, "unknown option '%s' in [%s]", key, group);
    return;
  }
  if (entry->arg == G_OPTION_ARG_NONE || (entry->arg == G_OPTION_ARG_CALLBACK && (entry->flags & G_OPTION_FLAG_NO_ARG)))
  {
    if (!is_enabling_value(value))
      strict_config_problem(problems, config_file,
          "'%s = %s' in [%s]: --%s takes no value, so the value is ignored and the option is enabled; "
          "remove the line to leave it disabled, or use '%s = 1'",
          key, value, group, key, key);
    return;
  }
  if (value[0] == '-')
  {
    strict_config_problem(problems, config_file,
        "'%s = %s' in [%s]: a value starting with '-' is read as another option", key, value, group);
    return;
  }
  if (entry->arg == G_OPTION_ARG_INT || entry->arg == G_OPTION_ARG_INT64)
  {
    const gchar *digits = value[0] == '+' ? value + 1 : value;
    if (digits[0] == '0' && digits[1] != '\0')
      strict_config_problem(problems, config_file,
          "'%s = %s' in [%s]: a number starting with 0 is read as octal or hexadecimal", key, value, group);
  }
}

static void check_strict_config_table_section(guint *problems, const gchar *config_file, GKeyFile *kf, const gchar *group)
{
  gsize   len = 0;
  gchar **keys = g_key_file_get_keys(kf, group, &len, NULL);
  for (gsize i = 0; i < len; i++)
  {
    gchar *value = g_key_file_get_value(kf, group, keys[i], NULL);
    if (keys[i][0] == '`' && g_strstr_len(keys[i] + 1, -1, "`"))
    {
      if (strict_config_masking_function_exists != NULL && value != NULL && !strict_config_masking_function_exists(value))
        strict_config_problem(problems, config_file, "unknown masking function '%s' for %s in [%s]", value, keys[i], group);
    }
    else if (!g_strv_contains(config_table_keys, keys[i]) &&
             !(g_str_has_prefix(keys[i], COLUMNS_ON_SELECT_REPLACE "_`") && g_str_has_suffix(keys[i], "`")))
    {
      strict_config_problem(problems, config_file, "unknown key '%s' in table section [%s]", keys[i], group);
    }
    g_free(value);
  }
  g_strfreev(keys);
}

// With --strict-config, reports everything in a loaded config file that would
// be ignored or misread, and fails if there is any. Only the table sections and
// the mydumper* and myloader* groups are checked: the file can also be a MySQL
// option file, with groups for other programs.
static void check_strict_config(GKeyFile *kf, const gchar *config_file, const gchar *program)
{
  static const gchar *const programs[] = {"mydumper", "myloader", NULL};
  guint                     problems = 0;
  gsize                     len = 0;
  gchar                   **groups = g_key_file_get_groups(kf, &len);
  for (gsize i = 0; i < len; i++)
  {
    const gchar *group = groups[i];
    if (group[0] == '`')
    {
      // As load_per_table_info_from_key_file() recognizes them
      if (strlen(group) > 1 && g_strstr_len(group, -1, "`.`") && g_str_has_suffix(group, "`"))
        check_strict_config_table_section(&problems, config_file, kf, group);
      else
        strict_config_problem(&problems, config_file, "table section [%s] is not named [`database`.`table`]", group);
      continue;
    }
    for (guint p = 0; programs[p] != NULL; p++)
    {
      gsize prefix_len = strlen(programs[p]);
      if (g_ascii_strncasecmp(group, programs[p], prefix_len))
        continue;
      if (strncmp(group, programs[p], prefix_len))
      {
        strict_config_problem(&problems, config_file, "group [%s] is ignored: group names are case-sensitive", group);
        break;
      }
      const gchar *suffix = group + prefix_len;
      gboolean     variables = FALSE;
      if (g_str_has_prefix(suffix, "_session_variables"))
      {
        suffix += strlen("_session_variables");
        variables = TRUE;
      }
      else if (g_str_has_prefix(suffix, "_global_variables"))
      {
        suffix += strlen("_global_variables");
        variables = TRUE;
      }
      if (!is_product_group_suffix(suffix))
      {
        strict_config_problem(&problems, config_file, "group [%s] is not read by %s", group, programs[p]);
        break;
      }
      // The options of the other program are not known here
      if (!variables && !g_strcmp0(programs[p], program))
      {
        gsize   key_len = 0;
        gchar **keys = g_key_file_get_keys(kf, group, &key_len, NULL);
        for (gsize k = 0; k < key_len; k++)
        {
          gchar *value = g_key_file_get_value(kf, group, keys[k], NULL);
          check_strict_config_option(&problems, config_file, group, keys[k], value ? value : "");
          g_free(value);
        }
        g_strfreev(keys);
      }
      break;
    }
  }
  g_strfreev(groups);
  if (problems > 0)
    m_critical("--strict-config: %u problem(s) in config file %s, see the warnings above", problems, config_file);
}

static GKeyFile *load_common_config_file(gchar *config_file)
{
  GKeyFile *kf = load_config_file(config_file);
  if (kf == NULL && strict_config)
    m_critical("--strict-config: config file %s could not be loaded, see the warning above", config_file);
  return kf;
}

void initialize_common_options(option_context_factory factory, const gchar *group)
{
  new_option_context = factory;
  pwd = g_get_current_dir();

  if (!optimize_key_engines)
  {
    optimize_key_engines = m_glistsplit("InnoDB,ROCKSDB");
  }

  if (defaults_file == NULL)
  {
    if (g_file_test(DEFAULTS_FILE, G_FILE_TEST_EXISTS))
    {
      defaults_file = g_strdup(DEFAULTS_FILE);
    }
  }
  else
  {
    if (!g_file_test(defaults_file, G_FILE_TEST_EXISTS))
    {
      m_critical("Default file %s not found", defaults_file);
    }
  }

  if (defaults_extra_file != NULL)
  {
    if (!g_file_test(defaults_extra_file, G_FILE_TEST_EXISTS))
    {
      m_critical("Default extra file %s not found", defaults_extra_file);
    }
  }
  else
  {
    if (defaults_file == NULL)
    {
      trace("Using no configuration file");
      return;
    }
  }

  if (defaults_file == NULL)
  {
    defaults_file = defaults_extra_file;
    defaults_extra_file = NULL;
  }

  trace("Using default file: %s %s", defaults_file, defaults_extra_file);

  // Do not free the relative path: the string was allocated by the command line
  // parse, and that GOptionContext still records it. A failed parse on that
  // context would free it again (issue #2302).
  if (!g_path_is_absolute(defaults_file))
  {
    defaults_file = g_build_filename(pwd, defaults_file, NULL);
  }

  key_file = load_common_config_file(defaults_file);

  if (key_file != NULL)
  {
    if (g_key_file_has_group(key_file, group))
    {
      parse_key_file_group(key_file, group);
      set_connection_defaults_file_and_group(defaults_file, group);
    }
    if (g_key_file_has_group(key_file, "client"))
    {
      set_connection_defaults_file_and_group(defaults_file, NULL);
    }
    // After the parse, so that strict-config can be set in the file itself
    if (strict_config)
      check_strict_config(key_file, defaults_file, group);
  }
  else
    set_connection_defaults_file_and_group(defaults_file, NULL);

  if (defaults_extra_file == NULL)
    return;

  // Not freed, for the same reason as defaults_file above.
  if (!g_path_is_absolute(defaults_extra_file))
  {
    defaults_extra_file = g_build_filename(pwd, defaults_extra_file, NULL);
  }

  GKeyFile *extra_key_file = load_common_config_file(defaults_extra_file);

  if (extra_key_file != NULL)
  {
    if (g_key_file_has_group(extra_key_file, group))
    {
      trace("Parsing extra key file");
      parse_key_file_group(extra_key_file, group);
      set_connection_defaults_file_and_group(defaults_extra_file, group);
    }
    if (g_key_file_has_group(extra_key_file, "client"))
    {
      set_connection_defaults_file_and_group(defaults_extra_file, NULL);
    }
    if (strict_config)
      check_strict_config(extra_key_file, defaults_extra_file, group);
  }
  else
    set_connection_defaults_file_and_group(defaults_extra_file, NULL);

  trace("Merging config files user");

  m_key_file_merge(key_file, extra_key_file);

  //  g_key_file_free(extra_key_file);
}

void load_tables()
{
  load_include_tables();
  load_omit_tables();
}

void remove_definer_from_gchar(char *str)
{
  char *from = g_strstr_len(str, 50, " DEFINER=");
  if (from)
  {
    from++;
    char *to = g_strstr_len(from, 110, " ");
    if (to)
    {
      while (from != to)
      {
        from[0] = ' ';
        from++;
      }
    }
  }
}

void remove_definer(GString *data)
{
  remove_definer_from_gchar(data->str);
}

void replace_definer_from_string(GString *data, char *_replace)
{
  char *from = g_strstr_len(data->str, 50, " DEFINER=");
  if (from)
  {
    from++;
    char *to = g_strstr_len(from, 110, " ");
    if (to)
    {
      gchar *_find = g_strndup(from, to - from);
      g_string_replace(data, _find, _replace, 1);
      g_free(_find);
    }
  }
}

void update_definer(GString *statement, gchar *replace_definer_str, gboolean skip_definer)
{
  if (g_str_has_prefix(statement->str, "CREATE"))
  {
    if (skip_definer)
      remove_definer(statement);
    else if (replace_definer_str)
      replace_definer_from_string(statement, replace_definer_str);
  }
}

void replace_definer_from_gchar(GString *output_data, char *str, char *_replace)
{
  char *from = g_strstr_len(str, 50, " DEFINER=") + 10;
  if (from)
  {
    g_string_append_len(output_data, str, from - str - 1);
    g_string_append(output_data, _replace);
    char *to = g_strstr_len(from, 110, " ");
    if (to)
    {
      g_string_append(output_data, to);
    }
  }
}

void print_version(const gchar *program)
{
  GString *str = g_string_new(program);
  g_string_append_printf(str, " v%s, built against %s %s", VERSION, DB_LIBRARY, MYSQL_VERSION_STR);
#ifdef WITH_SSL
  g_string_append(str, " with SSL support");
#endif
  if (machine_log_json_enabled())
  {
    gchar *escaped_program = g_strescape(program, NULL);
    gchar *escaped_library = g_strescape(DB_LIBRARY, NULL);
    gchar *escaped_mysql_version = g_strescape(MYSQL_VERSION_STR, NULL);
    g_print("{\"schema_version\":\"1\",\"event_version\":\"1\",\"kind\":\"event\",\"event\":\"version\",\"phase\":\"startup\",\"status\":\"started\",\"tool\":\"%s\",\"program\":\"%s\",\"version\":\"%s\",\"db_library\":\"%s\",\"db_library_version\":\"%s\",\"ssl\":%s}\n",
        escaped_program != NULL ? escaped_program : "",
        escaped_program != NULL ? escaped_program : "",
        VERSION,
        escaped_library != NULL ? escaped_library : "",
        escaped_mysql_version != NULL ? escaped_mysql_version : "",
#ifdef WITH_SSL
        "true"
#else
        "false"
#endif
    );
    g_free(escaped_program);
    g_free(escaped_library);
    g_free(escaped_mysql_version);
  }
  else
  {
    g_print("%s\n", str->str);
  }
  g_string_free(str, TRUE);
}

gboolean stream_arguments_callback(const gchar *option_name, const gchar *value, gpointer data, GError **error)
{
  *error = NULL;
  (void)data;
  if (g_strstr_len(option_name, 8, "--stream"))
  {
    stream = TRUE;
    use_defer = FALSE;

    if (value == NULL || !g_ascii_strcasecmp(value, "TRADITIONAL") || !g_ascii_strcasecmp(value, "0"))
    {
      return TRUE;
    }

    guint64 val = strtol(value, NULL, 10);
    if (errno == ERANGE || val > 7)
    {
      g_error("Value out of range on --stream");
      return FALSE;
    }

    if (!g_ascii_strcasecmp(value, "NO_DELETE"))
    {
      no_delete = TRUE;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, "NO_STREAM_AND_NO_DELETE"))
    {
      no_delete = TRUE;
      no_stream = TRUE;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, "NO_STREAM"))
    {
      no_stream = TRUE;
      return TRUE;
    }
    if (!g_ascii_strcasecmp(value, "UNPACK"))
    {
      no_delete = TRUE;
      dry_run = TRUE;
      return TRUE;
    }

    if (!val)
    {
      g_set_error(error, G_OPTION_ERROR, G_OPTION_ERROR_BAD_VALUE,
          "Invalid value '%s' for --stream. Accepts NO_STREAM, NO_DELETE, "
          "NO_STREAM_AND_NO_DELETE, UNPACK, TRADITIONAL or a number from 0 to 7",
          value);
      return FALSE;
    }

    if ((val) & (1 << (2)))
      no_stream = TRUE;
    if ((val) & (1 << (1)))
      no_delete = TRUE;
    if ((val) & (1 << (0)))
      no_sync = TRUE;
    return TRUE;
  }
  return FALSE;
}

/* The CPU limit set by the cgroup of the process, rounded up, or 0 if it has
 * none. cpu_max is the content of cgroup v2 cpu.max ("max 100000" or
 * "400000 100000"), quota and period those of cgroup v1 cpu.cfs_quota_us
 * (-1 means no limit) and cpu.cfs_period_us. Any can be NULL. */
guint cgroup_cpu_limit(const gchar *cpu_max, const gchar *quota, const gchar *period)
{
  gint64 q = 0, p = 0;
  if (cpu_max)
  {
    gchar **fields = g_strsplit_set(cpu_max, " \n", 3);
    if (fields[0] && fields[1] && g_strcmp0(fields[0], "max"))
    {
      q = g_ascii_strtoll(fields[0], NULL, 10);
      p = g_ascii_strtoll(fields[1], NULL, 10);
    }
    g_strfreev(fields);
  }
  else if (quota && period)
  {
    q = g_ascii_strtoll(quota, NULL, 10);
    p = g_ascii_strtoll(period, NULL, 10);
  }
  if (q <= 0 || p <= 0)
    return 0;
  return (guint)MIN((q + p - 1) / p, (gint64)G_MAXUINT);
}

/* g_get_num_processors() only looks at the CPU affinity: in a container with
 * a CPU limit it returns the CPUs of the host. */
guint get_available_cpus()
{
  guint  cpus = g_get_num_processors();
  gchar *cpu_max = NULL, *quota = NULL, *period = NULL;
  if (!g_file_get_contents("/sys/fs/cgroup/cpu.max", &cpu_max, NULL, NULL))
  {
    g_file_get_contents("/sys/fs/cgroup/cpu/cpu.cfs_quota_us", &quota, NULL, NULL);
    g_file_get_contents("/sys/fs/cgroup/cpu/cpu.cfs_period_us", &period, NULL, NULL);
  }
  guint limit = cgroup_cpu_limit(cpu_max, quota, period);
  g_free(cpu_max);
  g_free(quota);
  g_free(period);
  if (limit > 0 && limit < cpus)
    cpus = limit;
  return MAX(cpus, 1);
}

void check_num_threads()
{
  if (!num_threads)
  {
    guint cpus = get_available_cpus();
    if (num_threads_set)
      num_threads = cpus;
    else
    {
      num_threads = MAX(cpus * AUTO_THREADS_PERCENT / 100, MIN_THREAD_COUNT);
      g_message("--threads not set, using %u threads: %u%% of %u available CPUs", num_threads, AUTO_THREADS_PERCENT, cpus);
    }
  }

  if (num_threads < MIN_THREAD_COUNT)
  {
    g_warning("Invalid number of threads %d, setting to %d", num_threads, MIN_THREAD_COUNT);
    num_threads = MIN_THREAD_COUNT;
  }

  if (!max_threads_per_table)
    max_threads_per_table = num_threads;

  if (!num_non_transactional_threads_set)
    num_non_transactional_threads = num_threads;
  else if (!num_non_transactional_threads)
  {
    num_non_transactional_threads = get_available_cpus();
  }
}

static void emit_runtime_log_event(GLogLevelFlags level, const gchar *event, const gchar *status, const gchar *source_api, const gchar *message)
{
  if (!machine_log_json_enabled())
  {
    return;
  }

  machine_log_event(G_LOG_DOMAIN, level,
      "MESSAGE", message,
      "EVENT", event,
      "PHASE", "runtime",
      "STATUS", status,
      "SOURCE_API", source_api,
      "FATAL", (level & (G_LOG_LEVEL_ERROR | G_LOG_LEVEL_CRITICAL)) != 0U ? "true" : "false",
      NULL);
}

void runtime_message(const char *fmt, ...)
{
  va_list args;
  gchar  *c = NULL;

  va_start(args, fmt);
  c = g_strdup_vprintf(fmt, args);
  va_end(args);

  if (machine_log_json_enabled())
  {
    emit_runtime_log_event(G_LOG_LEVEL_MESSAGE, "process_notice", "progress",
        "runtime_message", c);
  }
  else
  {
    g_message("%s", c);
  }
  g_free(c);
}

void m_message(const char *fmt, ...)
{
  va_list args;
  gchar  *c = NULL;

  va_start(args, fmt);
  c = g_strdup_vprintf(fmt, args);
  va_end(args);

  if (machine_log_json_enabled())
  {
    emit_runtime_log_event(G_LOG_LEVEL_MESSAGE, "process_notice", "progress",
        "m_message", c);
  }
  else
  {
    g_message("%s", c);
  }
  g_free(c);
}

void m_warning(const char *fmt, ...)
{
  va_list args;
  gchar  *c = NULL;

  va_start(args, fmt);
  c = g_strdup_vprintf(fmt, args);
  va_end(args);

  if (machine_log_json_enabled())
  {
    emit_runtime_log_event(G_LOG_LEVEL_WARNING, "process_warning", "warning",
        "m_warning", c);
  }
  else
  {
    g_warning("%s", c);
  }
  g_free(c);
}

void m_critical(const char *fmt, ...)
{
  va_list args;
  gchar  *c = NULL;

  va_start(args, fmt);
  c = g_strdup_vprintf(fmt, args);
  va_end(args);
  if (main_connection != NULL)
    execute_gstring(main_connection, set_global_back);
  if (machine_log_json_enabled())
  {
    emit_runtime_log_event(G_LOG_LEVEL_CRITICAL, "process_error", "failed",
        "m_critical", c);
  }
  else
  {
    g_critical("%s", c);
  }
  g_free(c);
  exit(EXIT_FAILURE);
}

void m_error(const char *fmt, ...)
{
  va_list args;
  gchar  *c = NULL;

  va_start(args, fmt);
  c = g_strdup_vprintf(fmt, args);
  va_end(args);
  // g_error() is fatal, so glib skips the handler that writes to --logfile
  // (it is not registered with G_LOG_FLAG_FATAL) and the message only reaches
  // stderr. Write it to the log file first, so the reason is not lost.
  if (logoutfile != NULL && !machine_log_json_enabled())
    write_log_file(G_LOG_DOMAIN, G_LOG_LEVEL_ERROR, c, NULL);
  if (main_connection != NULL)
    execute_gstring(main_connection, set_global_back);
  if (machine_log_json_enabled())
  {
    emit_runtime_log_event(G_LOG_LEVEL_ERROR, "process_error", "failed",
        "m_error", c);
    g_free(c);
    exit(EXIT_FAILURE);
  }
  g_error("%s", c);  // g_error exits program
}

/* Function to work around a bug in MariaDB which outputs the explicit
 * scehma for a sequence in a SHOW CREATE TABLE even if it is local to the
 * current table
 */
gchar *filter_sequence_schemas(const gchar *create_table)
{
  pcre2_code *re = NULL;
  int         error;
  PCRE2_SIZE  erroroffset;
  //  int ovector[12] = {0};
  gchar *out = g_strdup(create_table);

  //  re = pcre_compile("(?:nextval|lastval)\\((`.*`\\.(`.*`))\\)",
  //                    PCRE_CASELESS | PCRE_MULTILINE, &error, &erroroffset,
  //                    NULL);

  re = pcre2_compile((PCRE2_SPTR) "(?:nextval|lastval)\\((`.*`\\.(`.*`))\\)", PCRE2_ZERO_TERMINATED, PCRE2_CASELESS | PCRE2_MULTILINE, &error,
      &erroroffset, NULL);

  if (!re)
  {
    g_critical("Regular expression fail: %d", error);
    // We can safely continue here
  }
  else
  {
    int offset = 0;

    pcre2_match_data *match_data = pcre2_match_data_create_from_pattern(re, NULL);

    while ((
               pcre2_match(re, (PCRE2_SPTR)out, strlen(out), offset, 0, match_data, NULL)
               // pcre_exec(re, NULL, out, strlen(out), offset, 0, ovector, 12)

               ) > 0)
    {
      //      gchar* tmp = g_new(gchar, strlen(out));
      //      size_t tmp_pos = 0;
      /* Positions generated:
       * ovector 0 - 1: nextval(`test`.`s`)
       * ovector 2 - 3: `test`.`s`
       * ovector 4 - 5: `s`
       */
      /*      size_t write_len = ovector[2];

            memcpy(tmp, out, write_len);
            tmp_pos += write_len;
            write_len = ovector[5] - ovector[4];
            memcpy(tmp + tmp_pos, out + ovector[4], write_len);
            tmp_pos += write_len;
            write_len = strlen(out) - ovector[1] + 1;
            memcpy(tmp + tmp_pos, out + ovector[1] - 1, write_len);
            tmp[tmp_pos + write_len] = '\0';
            g_free(out);
            out = tmp;
            */
    }
  }
  return out;
}

GRecMutex *g_rec_mutex_new()
{
  GRecMutex *r = g_new0(GRecMutex, 1);
  g_rec_mutex_init(r);
  return r;
}

/*
  Read one line of data terminated by \n or maybe not terminated in case of EOF.

  FIXME: passing both *eof and *line here makes no sense. The caller may increment
  line by this condition:

  if (read_data(file, data, &eof) && !eof)
    ++line;
*/
gboolean read_data(FILE *file, GString *data, gboolean *eof, guint *line)
{
  // Perf: Larger buffer reduces syscalls (16KB vs 4KB)
  char   buffer[65536];
  size_t l;

  while (fgets(buffer, sizeof(buffer), file))
  {
    // Perf: Use memchr to find newline - SIMD optimized, O(n/16) vs O(n)
    // This is faster than strlen() which must scan to NUL terminator
    char *newline = memchr(buffer, '\n', sizeof(buffer));

    if (newline)
    {
      // Found newline - calculate exact length
      l = newline - buffer + 1;
    }
    else
    {
      // No newline found - use strlen for partial line
      l = strlen(buffer);
    }
    // Perf: Use g_string_append_len with known length (avoids strlen inside append)
    g_string_append_len(data, buffer, l);
    if (newline)
    {
      (*line)++;
      *eof = FALSE;
      return TRUE;
    }
  }

  if (feof(file))
  {
    *eof = TRUE;
    return TRUE;
  }

  return FALSE;
}

gchar *m_date_time_new_now_local()
{
  GString   *datetimestr = g_string_sized_new(26);
  GDateTime *datetime = g_date_time_new_now_local();
  g_string_append(datetimestr, g_date_time_format(datetime, "\%Y-\%m-\%d \%H:\%M:\%S"));
  g_string_append_printf(datetimestr, ".%d", g_date_time_get_microsecond(datetime));
  g_date_time_unref(datetime);
  return g_string_free(datetimestr, FALSE);
}

#if !GLIB_CHECK_VERSION(2, 68, 0)
guint g_string_replace(GString *_string,
    const gchar                *_find,
    const gchar                *_replace,
    guint                       _limit)
{
  gsize  f_len, r_len, pos;
  gchar *cur, *next;
  guint  n = 0;

  g_return_val_if_fail(_string != NULL, 0);
  g_return_val_if_fail(_find != NULL, 0);
  g_return_val_if_fail(_replace != NULL, 0);

  f_len = strlen(_find);
  r_len = strlen(_replace);
  cur = _string->str;

  while ((next = strstr(cur, _find)) != NULL)
  {
    pos = next - _string->str;
    g_string_erase(_string, pos, f_len);
    g_string_insert(_string, pos, _replace);
    cur = _string->str + pos + r_len;
    n++;
    /* Only match the empty string once at any given position, to
     * avoid infinite loops */
    if (f_len == 0)
    {
      if (cur[0] == '\0')
        break;
      else
        cur++;
    }
    if (n == _limit)
      break;
  }

  return n;
}
#endif

#if !GLIB_CHECK_VERSION(2, 36, 0)
/**
 * g_get_num_processors:
 *
 * Determine the approximate number of threads that the system will
 * schedule simultaneously for this process.  This is intended to be
 * used as a parameter to g_thread_pool_new() for CPU bound tasks and
 * similar cases.
 *
 * Returns: Number of schedulable threads, always greater than 0
 *
 * Since: 2.36
 */
guint g_get_num_processors(void)
{
#ifdef G_OS_WIN32
  unsigned int count;
  SYSTEM_INFO  sysinfo;
  DWORD_PTR    process_cpus;
  DWORD_PTR    system_cpus;

  /* This *never* fails, use it as fallback */
  GetNativeSystemInfo(&sysinfo);
  count = (int)sysinfo.dwNumberOfProcessors;

  if (GetProcessAffinityMask(GetCurrentProcess(),
          &process_cpus, &system_cpus))
  {
    unsigned int af_count;

    for (af_count = 0; process_cpus != 0; process_cpus >>= 1)
      if (process_cpus & 1)
        af_count++;

    /* Prefer affinity-based result, if available */
    if (af_count > 0)
      count = af_count;
  }

  if (count > 0)
    return count;
#elif defined(_SC_NPROCESSORS_ONLN) && defined(THREADS_POSIX) && defined(HAVE_PTHREAD_GETAFFINITY_NP)
  {
    int       idx;
    int       ncores = MIN(sysconf(_SC_NPROCESSORS_ONLN), CPU_SETSIZE);
    cpu_set_t cpu_mask;
    CPU_ZERO(&cpu_mask);

    int af_count = 0;
    int err = pthread_getaffinity_np(pthread_self(), sizeof(cpu_mask), &cpu_mask);
    if (!err)
      for (idx = 0; idx < ncores && idx < CPU_SETSIZE; ++idx)
        af_count += CPU_ISSET(idx, &cpu_mask);

    int count = (af_count > 0) ? af_count : ncores;
    return count;
  }
#elif defined(_SC_NPROCESSORS_ONLN)
  {
    int count;

    count = sysconf(_SC_NPROCESSORS_ONLN);
    if (count > 0)
      return count;
  }
#elif defined HW_NCPU
  {
    int    mib[2], count = 0;
    size_t len;

    mib[0] = CTL_HW;
    mib[1] = HW_NCPU;
    len = sizeof(count);

    if (sysctl(mib, 2, &count, &len, NULL, 0) == 0 && count > 0)
      return count;
  }
#endif

  return 1; /* Fallback */
}
#endif

char *double_quoute_protect(char *r)
{
  GString *s = g_string_new_len(r, strlen(r) + 1);
  g_string_replace(s, "\"", "\"\"", 0);
  g_assert(s->str != r);
  r = g_string_free(s, FALSE);
  return r;
}

char *backtick_protect(char *r)
{
  GString *s = g_string_new_len(r, strlen(r) + 1);
  g_string_replace(s, "`", "``", 0);
  g_assert(s->str != r);
  r = g_string_free(s, FALSE);
  return r;
}

char *newline_protect(char *r)
{
  GString *s = g_string_new_len(r, strlen(r) + 1);
  g_string_replace(s, "\n", "\u10000", 0);
  g_assert(s->str != r);
  r = g_string_free(s, FALSE);
  return r;
}

char *newline_unprotect(char *r)
{
  GString *s = g_string_new_len(r, strlen(r) + 1);
  g_string_replace(s, "\u10000", "\n", 0);
  g_assert(s->str != r);
  r = g_string_free(s, FALSE);
  return r;
}

extern gboolean debug;

static __thread char  __name_buf[32];
static __thread char *__thread_name = NULL;

const char *get_thread_name(void)
{
  return __thread_name;
}

gboolean machine_log_json_enabled(void)
{
  return machine_log_json;
}

void set_thread_name(const char *format, ...)
{
  va_list args;
  va_start(args, format);
  vsnprintf(__name_buf, sizeof(__name_buf), format, args);
  va_end(args);
  __thread_name = __name_buf;
}

void trace(const char *format, ...)
{
  if (!debug)
    return;
  char format2[1024];
  char msg[1024];
  if (__thread_name)
    snprintf(format2, sizeof(format2), "[%s] %s", __thread_name, format);
  else
    snprintf(format2, sizeof(format2), "[%p] %s", g_thread_self(), format);
  va_list args;
  va_start(args, format);
  vsnprintf(msg, sizeof(msg), format2, args);
  va_end(args);
  g_debug("%s", msg);
}

#define WIDTH 40

void print_int(const char *_key, int val, gboolean comment)
{
  printf("%s%s%*s= %d\n", comment ? "# " : "", _key, WIDTH - (int)(strlen(_key)) - (comment ? 2 : 0), "", val);
}

void print_string(const char *_key, const char *val)
{
  if (val)
    printf("%s%*s= %s\n", _key, WIDTH - (int)(strlen(_key)), "", val);
  else
    printf("# %s%*s= \n", _key, WIDTH - (int)(strlen(_key)) - 2, "");
}

void print_bool(const char *_key, gboolean val)
{
  if (val)
    printf("%s%*s= TRUE\n", _key, WIDTH - (int)(strlen(_key)), "");
  else
    printf("# %s%*s= FALSE\n", _key, WIDTH - (int)(strlen(_key)) - 2, "");
}

void print_list(const char *_key, GList *list, gchar *f(void *))
{
  if (list)
  {
    printf("%s%*s= %s", _key, WIDTH - (int)(strlen(_key)), "", f ? f(list->data) : (gchar *)(list->data));
    list = list->next;
    while (list)
    {
      printf(",%s", f ? f(list->data) : (gchar *)(list->data));
      list = list->next;
    }
    printf("\n");
  }
  else
  {
    printf("# %s%*s= \n", _key, WIDTH - (int)(strlen(_key)) - 2, "");
  }
}

gchar *gpointer_to_gchar(void *p)
{
  return g_strdup_printf("%d", GPOINTER_TO_INT(p));
}

void print_common()
{
  if (num_non_transactional_threads_set)
  {
    gchar *threads = g_strdup_printf("%u:%u", num_non_transactional_threads, num_threads);
    print_string("threads", threads);
    g_free(threads);
  }
  else if (num_threads_set)
    print_int("threads", num_threads, FALSE);
  else
    print_string("threads", NULL);
  print_bool("version", program_version);
  print_int("verbose", verbose, FALSE);
  print_bool("debug", debug);
  print_bool("machine-log-json", machine_log_json);
  print_list("ignore-errors", ignore_errors_list, gpointer_to_gchar);
  print_string("defaults-file", defaults_file);
  print_string("defaults-extra-file", defaults_extra_file);
  print_string("source-control-command", sourcecontrolcommand2str(source_control_command));
  print_list("optimize-keys-engines", optimize_key_engines, NULL);
  print_string("server-version", server_version_arg);
  print_bool("dry-run", dry_run);
  print_string("throttle", throttle_variable ? g_strdup_printf("%s=%d", throttle_variable, throttle_value) : NULL);
}

void append_alter_table(GString *alter_table_statement, char *table)
{
  g_string_append(alter_table_statement, "ALTER TABLE ");
  g_string_append_c(alter_table_statement, identifier_quote_character);
  g_string_append(alter_table_statement, table);
  g_string_append_c(alter_table_statement, identifier_quote_character);
  g_string_append(alter_table_statement, " ");
}

void finish_alter_table(GString *alter_table_statement)
{
  gsize end = alter_table_statement->len;
  while (end > 0 && g_ascii_isspace(alter_table_statement->str[end - 1]))
    end--;
  if (end > 0 && alter_table_statement->str[end - 1] == ',')
    g_string_truncate(alter_table_statement, end - 1);
  g_string_append(alter_table_statement, ";\n");
}

// Engine names are compared case-insensitively: the server reports them in its
// own case (InnoDB, ROCKSDB) and users can write them in any case.
gboolean is_engine_in_list(GList *engines, const gchar *engine)
{
  if (engine == NULL)
    return FALSE;
  for (GList *l = engines; l; l = l->next)
    if (!g_ascii_strcasecmp(l->data, engine))
      return TRUE;
  return FALSE;
}

// Sets the ENGINE of a SHOW CREATE TABLE statement: on its table options line,
// the first line that starts with ')', adding ENGINE= when it is missing (as in
// ANSI mode), and on the partition definitions that follow it.
void set_create_table_engine(GString *statement, const gchar *engine)
{
  GRegex *regex = g_regex_new("\\bENGINE\\s*=\\s*\\w+", G_REGEX_CASELESS | G_REGEX_RAW, 0, NULL);
  gchar  *options_line = g_str_has_prefix(statement->str, ")") ? statement->str : g_strstr_len(statement->str, -1, "\n)");
  if (options_line == NULL || regex == NULL)
  {
    if (regex)
      g_regex_unref(regex);
    return;
  }
  if (options_line[0] == '\n')
    options_line++;
  gsize    offset = options_line - statement->str;
  gchar   *line_end = g_strstr_len(options_line, -1, "\n");
  gsize    options_len = line_end ? (gsize)(line_end - options_line) : strlen(options_line);
  gchar   *options = g_strndup(options_line, options_len);
  gchar   *engine_option = g_strdup_printf("ENGINE=%s", engine);
  GString *tail = g_string_new(NULL);
  if (g_regex_match(regex, options, 0, NULL))
  {
    gchar *replaced = g_regex_replace_literal(regex, options, -1, 0, engine_option, 0, NULL);
    g_string_append(tail, replaced);
    g_free(replaced);
  }
  else
  {
    g_string_append_c(tail, ')');
    g_string_append_c(tail, ' ');
    g_string_append(tail, engine_option);
    // keep a space before the options that were already there
    if (options[1] != '\0' && options[1] != ' ' && options[1] != ';')
      g_string_append_c(tail, ' ');
    g_string_append(tail, options + 1);
  }
  if (line_end)
  {
    gchar *partition_option = g_strdup_printf("ENGINE = %s", engine);
    gchar *replaced = g_regex_replace_literal(regex, line_end, -1, 0, partition_option, 0, NULL);
    g_string_append(tail, replaced);
    g_free(replaced);
    g_free(partition_option);
  }
  g_string_truncate(statement, offset);
  g_string_append(statement, tail->str);
  g_string_free(tail, TRUE);
  g_free(engine_option);
  g_free(options);
  g_regex_unref(regex);
}

// Tells if a '  CONSTRAINT <name> ...' line of SHOW CREATE TABLE defines a
// CHECK constraint: the keyword after the (quoted) constraint name is CHECK.
gboolean is_check_constraint_line(const gchar *line)
{
  const gchar *p = line;
  while (g_ascii_isspace(*p))
    p++;
  if (g_ascii_strncasecmp(p, "CONSTRAINT", 10) != 0)
    return FALSE;
  p += 10;
  while (g_ascii_isspace(*p))
    p++;
  if (*p == '`' || *p == '"')
  {
    gchar q = *p++;
    while (*p)
    {
      if (*p == q && *(p + 1) == q)
        p += 2;
      else if (*p == q)
        break;
      else
        p++;
    }
    if (*p != q)
      return FALSE;
    p++;
  }
  else
  {
    while (*p && !g_ascii_isspace(*p) && *p != '(')
      p++;
  }
  while (g_ascii_isspace(*p))
    p++;
  return g_ascii_strncasecmp(p, "CHECK", 5) == 0 && (g_ascii_isspace(p[5]) || p[5] == '(');
}

// default_engine is the engine the table is created with when the statement
// has no ENGINE= (SHOW CREATE TABLE omits it in ANSI mode, #2301): the target's
// default_storage_engine. NULL when unknown.
// With keep_check_constraints, CHECK constraints stay in the CREATE TABLE and
// only the other constraints (FOREIGN KEY) go to alter_table_constraint_statement:
// adding a CHECK constraint afterwards rebuilds the table (#2326).
int global_process_create_table_statement(gchar *statement, GString *create_table_statement, GString *alter_table_statement, GString *alter_table_constraint_statement, gchar *real_table, gboolean split_indexes, gboolean keep_check_constraints, gboolean table_option_modifier(GString *), const gchar *default_engine)
{
  int     flag = 0;
  gchar **split_file = g_strsplit(statement, "\n", -1);
  gchar  *autoinc_column = NULL;
  append_alter_table(alter_table_statement, real_table);
  append_alter_table(alter_table_constraint_statement, real_table);
  int      fulltext_counter = 0;
  int      i = 0;
  gchar   *engine_pos = NULL;
  gboolean engine_found = FALSE;
  guint    index_in_alter_counter = 0;
  while (!g_strstr_len(split_file[i], -1, "("))
  {
    i++;
  }
  for (; i < (int)g_strv_length(split_file); i++)
  {
    if (split_indexes && (g_strstr_len(split_file[i], 5, "  KEY") || g_strstr_len(split_file[i], 8, "  UNIQUE") || g_strstr_len(split_file[i], 9, "  SPATIAL") || g_strstr_len(split_file[i], 10, "  FULLTEXT") || g_strstr_len(split_file[i], 7, "  INDEX")))
    {
      // Ignore if the first column of the index is the AUTO_INCREMENT column
      if ((autoinc_column != NULL) && (g_strrstr(split_file[i], autoinc_column)))
      {
        g_string_append(create_table_statement, split_file[i]);
        g_string_append_c(create_table_statement, '\n');
      }
      else
      {
        index_in_alter_counter++;
        flag |= IS_ALTER_TABLE_PRESENT;
        if (g_strrstr(split_file[i], "  FULLTEXT"))
          fulltext_counter++;
        if (fulltext_counter > 1)
        {
          fulltext_counter = 1;
          finish_alter_table(alter_table_statement);
          append_alter_table(alter_table_statement, real_table);
          index_in_alter_counter = 1;
        }
        else if (optimize_keys_batchsize > 0 && index_in_alter_counter > optimize_keys_batchsize)
        {
          finish_alter_table(alter_table_statement);
          append_alter_table(alter_table_statement, real_table);
          index_in_alter_counter = 1;
        }
        g_string_append(alter_table_statement, "\n ADD");
        g_string_append(alter_table_statement, split_file[i]);
      }
    }
    else
    {
      if (g_strstr_len(split_file[i], 12, "  CONSTRAINT") && !(keep_check_constraints && is_check_constraint_line(split_file[i])))
      {
        flag |= INCLUDE_CONSTRAINT;
        g_string_append(alter_table_constraint_statement, "\n ADD");
        g_string_append(alter_table_constraint_statement, split_file[i]);
      }
      else
      {
        if (g_strrstr(split_file[i], "AUTO_INCREMENT"))
        {
          gchar **autoinc_split = g_strsplit(split_file[i], identifier_quote_character_str, 3);
          autoinc_column = g_strdup_printf("(%c%s%c", identifier_quote_character, autoinc_split[1], identifier_quote_character);
        }
        g_string_append(create_table_statement, split_file[i]);
        g_string_append_c(create_table_statement, '\n');
      }
    }
    engine_pos = g_strrstr(split_file[i], "ENGINE=");
    if (engine_pos)
    {
      engine_pos += 7;
      engine_found = TRUE;
      gchar *engine = g_strndup(engine_pos, strcspn(engine_pos, " ;,)"));
      if (is_engine_in_list(optimize_key_engines, engine))
        flag |= IS_TRX_TABLE;
      g_free(engine);
    }
  }
  if (!engine_found && is_engine_in_list(optimize_key_engines, default_engine))
    flag |= IS_TRX_TABLE;
  if (table_option_modifier)
    table_option_modifier(create_table_statement);
  g_string_replace(create_table_statement, ",\n)", "\n)", 0);
  finish_alter_table(alter_table_statement);
  finish_alter_table(alter_table_constraint_statement);
  return flag;
}

/*
void initialize_conf_per_table(struct configuration_per_table *cpt){
  cpt->all_anonymized_function=g_hash_table_new ( g_str_hash, g_str_equal );
  cpt->all_where_per_table=g_hash_table_new ( g_str_hash, g_str_equal );
  cpt->all_limit_per_table=g_hash_table_new ( g_str_hash, g_str_equal );
  cpt->all_num_threads_per_table=g_hash_table_new ( g_str_hash, g_str_equal );

  cpt->all_columns_on_select_per_table=g_hash_table_new ( g_str_hash, g_str_equal );
  cpt->all_columns_on_select_replace_per_table=g_hash_table_new ( g_str_hash, g_str_equal );
  cpt->all_columns_on_insert_per_table=g_hash_table_new ( g_str_hash, g_str_equal );

  cpt->all_object_to_export=g_hash_table_new ( g_str_hash, g_str_equal );
  cpt->all_object_to_import=g_hash_table_new ( g_str_hash, g_str_equal );

  cpt->all_partition_regex_per_table=g_hash_table_new ( g_str_hash, g_str_equal );

  cpt->all_rows_per_table=g_hash_table_new ( g_str_hash, g_str_equal );
}
*/

gboolean str_list_has_str(gchar **str_list, const gchar *str)
{
  guint i = 0;
  for (i = 0; i < g_strv_length(str_list); i++)
  {
    if (g_strcmp0(str_list[i], str) == 0)
    {
      return TRUE;
    }
  }
  return FALSE;
}

void parse_object_scope(struct object_scope *object_scope, gchar *val)
{
  object_scope->no_data = FALSE;
  object_scope->no_schema = FALSE;
  object_scope->no_view = FALSE;
  object_scope->no_trigger = FALSE;
  object_scope->no_index = FALSE;
  object_scope->no_constraint = FALSE;
  if (!val)
    return;
  gchar **split_option = g_strsplit(val, ",", 4);
  object_scope->no_data = !str_list_has_str(split_option, "DATA");
  object_scope->no_schema = !str_list_has_str(split_option, "SCHEMA");
  object_scope->no_trigger = !str_list_has_str(split_option, "TRIGGER");
  if (str_list_has_str(split_option, "ALL"))
  {
    object_scope->no_data = FALSE;
    object_scope->no_schema = FALSE;
    object_scope->no_view = FALSE;
    object_scope->no_index = FALSE;
    object_scope->no_constraint = FALSE;
    object_scope->no_trigger = FALSE;
  }
  if (str_list_has_str(split_option, "NONE"))
  {
    object_scope->no_data = TRUE;
    object_scope->no_schema = TRUE;
    object_scope->no_view = TRUE;
    object_scope->no_index = TRUE;
    object_scope->no_constraint = TRUE;
    object_scope->no_trigger = TRUE;
  }
  g_strfreev(split_option);
}

gchar *build_dbt_key(gchar *a, gchar *b)
{
  return g_strdup_printf("%c%s%c.%c%s%c", identifier_quote_character, a, identifier_quote_character, identifier_quote_character, b, identifier_quote_character);
}

gchar *build_config_file_dbt_key(const gchar *a, const gchar *b)
{
  return g_strdup_printf("`%s`.`%s`", a, b);
}

void discard_mysql_output(MYSQL *conn)
{
  MYSQL_RES *result = NULL;
  MYSQL_ROW  row = NULL;

  if (mysql_field_count(conn) > 0)
  {
    result = mysql_store_result(conn);
    if (result != NULL)
    {
      while ((row = mysql_fetch_row(result)))
      {
        (void)row;
      }
      mysql_free_result(result);
    }
    else if (mysql_errno(conn) != 0)
    {
      return;
    }
  }

  while (mysql_more_results(conn))
  {
    if (mysql_next_result(conn) != 0)
      return;
    if (mysql_field_count(conn) > 0)
    {
      result = mysql_store_result(conn);
      if (result != NULL)
      {
        while ((row = mysql_fetch_row(result)))
        {
          (void)row;
        }
        mysql_free_result(result);
      }
      else if (mysql_errno(conn) != 0)
      {
        return;
      }
    }
  }
}

gboolean should_ignore_error_code(guint error_code)
{
  if (ignore_errors_set == NULL)
    return FALSE;
  return g_hash_table_contains(ignore_errors_set, GINT_TO_POINTER(error_code));
}

static void m_log(MYSQL *conn, void log_fun_1(const char *, ...), void log_fun_2(const char *, ...), const char *fmt, va_list args)
{
  if (fmt && log_fun_1)
  {
    gchar   *c = g_strdup_vprintf(fmt, args);
    guint    mysql_error_code = mysql_errno(conn);
    gboolean ignored_error = log_fun_2 && should_ignore_error_code(mysql_error_code);
    if (machine_log_json_enabled() && mysql_error_code != 0)
    {
      GLogLevelFlags level = G_LOG_LEVEL_MESSAGE;
      gchar         *mysql_errno_text = g_strdup_printf("%u", mysql_error_code);
      gboolean       retryable = mysql_error_code == 1205 || mysql_error_code == 1213 ||
                                 mysql_error_code == 2006 || mysql_error_code == 2013;
      if (ignored_error || log_fun_1 == m_warning)
        level = G_LOG_LEVEL_WARNING;
      else if (log_fun_1 == m_error)
        level = G_LOG_LEVEL_ERROR;
      else if (log_fun_1 == m_critical)
        level = G_LOG_LEVEL_CRITICAL;
      machine_log_event(G_LOG_DOMAIN, level,
          "MESSAGE", c,
          "EVENT", "mysql_operation",
          "PHASE", "mysql",
          "STATUS", "failed",
          "MYSQL_ERRNO", mysql_errno_text,
          "SQLSTATE", mysql_sqlstate(conn),
          "RETRYABLE", retryable ? "true" : "false",
          "FATAL", (!ignored_error && log_fun_1 != m_message) ? "true" : "false",
          NULL);
      if (!ignored_error && log_fun_1 != m_message)
        errors++;
      g_free(mysql_errno_text);
    }
    else if (ignored_error)
    {
      log_fun_2("%s - ERROR %d: %s", c, mysql_error_code, mysql_error(conn));
    }
    else
    {
      if (mysql_error_code)
      {
        log_fun_1("%s - ERROR %d: %s", c, mysql_error_code, mysql_error(conn));
        if (log_fun_1 != m_message)
          errors++;
      }
      else
        log_fun_1("%s", c);
    }
    g_free(c);
  }
}

static gboolean m_queryv(MYSQL *conn, const gchar *query, void log_fun_1(const char *, ...), void log_fun_2(const char *, ...), const char *fmt, va_list args)
{
  if (!dry_run && mysql_query(conn, query))
  {
    m_log(conn, log_fun_1, log_fun_2, fmt, args);
    return TRUE;
  }
  return FALSE;
}

gboolean m_query(MYSQL *conn, const gchar *query, void log_fun(const char *, ...), const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  gboolean result = m_queryv(conn, query, log_fun, NULL, fmt, args);
  va_end(args);
  return result;
}

// Executes the query, if there is an error it send critical stopping the process unless the error is ignored
gboolean m_query_warning(MYSQL *conn, const gchar *query, const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  gboolean result = m_queryv(conn, query, m_warning, NULL, fmt, args);
  va_end(args);
  return result;
}

// Executes the query, if there is an error it send critical stopping the process unless the error is ignored
gboolean m_query_critical(MYSQL *conn, const gchar *query, const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  gboolean result = m_queryv(conn, query, m_critical, m_warning, fmt, args);
  va_end(args);
  return result;
}

gboolean m_query_ext(MYSQL *conn, const gchar *query, void log_fun_1(const char *, ...), void log_fun_2(const char *, ...), const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  gboolean result = m_queryv(conn, query, log_fun_1, log_fun_2, fmt, args);
  va_end(args);
  return result;
}

gboolean m_query_verbose(MYSQL *conn, const char *q, void log_fun(const char *, ...), const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  gboolean res = m_queryv(conn, q, log_fun, NULL, fmt, args);
  va_end(args);
  if (!res)
    g_message("%s: OK", q);
  return res;
}

MYSQL_RES *m_resultv(MYSQL_RES *m_result(MYSQL *), MYSQL *conn, const gchar *query, void log_fun_1(const char *, ...), void log_fun_2(const char *, ...), const char *fmt, va_list args)
{
  if (dry_run || m_queryv(conn, query, log_fun_1, log_fun_2, fmt, args))
    return NULL;

  MYSQL_RES *res = m_result(conn);
  if (!res)
    m_log(conn, log_fun_1, log_fun_2, fmt, args);
  return res;
}

MYSQL_RES *m_store_result_critical(MYSQL *conn, const gchar *query, const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  MYSQL_RES *result = m_resultv(mysql_store_result, conn, query, m_critical, m_warning, fmt, args);
  va_end(args);
  return result;
}

MYSQL_RES *m_store_result(MYSQL *conn, const gchar *query, void log_fun(const char *, ...), const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  MYSQL_RES *result = m_resultv(mysql_store_result, conn, query, log_fun, NULL, fmt, args);
  va_end(args);
  return result;
}

MYSQL_RES *m_store_result_free_query(MYSQL *conn, gchar *query, void log_fun(const char *, ...), const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  MYSQL_RES *result = m_resultv(mysql_store_result, conn, query, log_fun, NULL, fmt, args);
  va_end(args);
  g_free(query);
  return result;
}

MYSQL_RES *m_store_result_gstring(MYSQL *conn, GString *query, void log_fun(const char *, ...), const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  MYSQL_RES *result = m_resultv(mysql_store_result, conn, query->str, log_fun, NULL, fmt, args);
  va_end(args);
  return result;
}

MYSQL_RES *m_use_result(MYSQL *conn, const gchar *query, void log_fun(const char *, ...), const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  MYSQL_RES *result = m_resultv(mysql_use_result, conn, query, log_fun, NULL, fmt, args);
  va_end(args);
  return result;
}

struct M_ROW *m_store_result_row(MYSQL *conn, const gchar *query, void log_fun_1(const char *, ...), void log_fun_2(const char *, ...), const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  struct M_ROW *mr = g_new0(struct M_ROW, 1);
  mr->row = NULL;
  mr->res = m_resultv(mysql_store_result, conn, query, log_fun_1, log_fun_2, fmt, args);
  va_end(args);
  if (mr->res)
    mr->row = mysql_fetch_row(mr->res);
  return mr;
}

struct M_ROW *m_store_result_single_row(MYSQL *conn, const gchar *query, const char *fmt, ...)
{
  va_list args;
  va_start(args, fmt);
  struct M_ROW *mr = g_new0(struct M_ROW, 1);
  mr->row = NULL;
  mr->res = m_resultv(mysql_store_result, conn, query, m_critical, m_warning, fmt, args);
  if (mr->res)
  {
    mr->row = mysql_fetch_row(mr->res);

    if (!mr->row)
      m_log(conn, m_critical, m_warning, fmt, args);
  }
  va_end(args);
  return mr;
}

void m_store_result_row_free(struct M_ROW *mr)
{
  mysql_free_result(mr->res);
  g_free(mr);
}

void execute_set_names(MYSQL *conn, gchar *_set_names)
{
  gchar *_set_names_statement = set_names_statement_template(_set_names);
  m_query_warning(conn, _set_names_statement, "Not able to execute SET NAMES statement", NULL);
  g_free(_set_names_statement);
}

GThread *m_thread_new(const gchar *title, GThreadFunc func, gpointer data, const gchar *error_text)
{
  GThread *thread = g_thread_new(title, func, data);
  if (thread == NULL)
  {
    m_critical(error_text);
  }
  return thread;
}

void *monitor_throttling_thread(void *queue)
{
  (void)queue;
  guint  current_value;
  gchar *query = g_strdup_printf("SHOW GLOBAL STATUS LIKE '%s'", throttle_variable);
  g_message("Query %s", query);
  struct M_ROW *mr;
  MYSQL        *conn;
  conn = mysql_init(NULL);
  if (throttle_value == 0)
  {
    throttle_value = num_threads;
  }
  m_connect(conn);
  while (TRUE)
  {
    mr = m_store_result_single_row(conn, query, "We were not able to check: '%s'", throttle_variable);

    if (mr->res && mr->row)
    {
      current_value = atoi(mr->row[1]);

      if (current_value > throttle_value)
      {
        if (throttle_time == 0)
          throttle_time = 10000;
        else
          throttle_time += throttle_time;
        if (throttle_max_usleep_limit < throttle_time / 1000000)
          throttle_time = throttle_max_usleep_limit * 1000000;
        trace("Increasing throttle_time to: %d", throttle_time);
      }
      else if (current_value < throttle_value && throttle_time > 0)
      {
        throttle_time = throttle_time / 2;
        trace("Decreasing throttle_time to: %d", throttle_time);
      }
    }
    else
    {
      trace("Invalid query: %s", query);
    }
    m_store_result_row_free(mr);
    sleep(2);
  }

  return NULL;
}

void *m_coalesce_hash(GHashTable *ht, gchar *db_table_key, gchar *any_db_key, gchar *any_table_key)
{
  if (!ht)
    return NULL;
  void *r = g_hash_table_lookup(ht, db_table_key);
  if (r)
    return r;
  r = g_hash_table_lookup(ht, any_db_key);
  if (r)
    return r;
  r = g_hash_table_lookup(ht, any_table_key);
  return r;
}
