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
#include <fcntl.h>
#include <glib.h>
#include <glib/gstdio.h>
#include <mysql.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#include "myloader/myloader_common.h"

#include "myloader/myloader.h"
#include "myloader/myloader_arguments.h"
#include "myloader/myloader_control_job.h"
#include "myloader/myloader_database.h"
#include "myloader/myloader_global.h"
#include "myloader/myloader_process.h"
#include "myloader/myloader_restore_job.h"
#include "myloader/myloader_stream.h"
#include "myloader/myloader_table.h"

GHashTable *tbl_hash = NULL;
guint       refresh_table_list_interval = 100;
guint       refresh_table_list_counter = 1;
gboolean    skip_table_sorting = FALSE;
gchar     **zstd_decompress_cmd = NULL;
gchar     **gzip_decompress_cmd = NULL;
guint       max_number_tables_to_sort_in_table_list = 100000;

extern gboolean for_channel_incompatibility;
extern gchar   *tables_skiplist_file;

void initialize_common()
{
  refresh_table_list_counter = refresh_table_list_interval;
  tbl_hash = g_hash_table_new(g_str_hash, g_str_equal);

  if ((exec_per_thread_extension == NULL) && (exec_per_thread != NULL))
    m_critical("--exec-per-thread-extension needs to be set when --exec-per-thread (%s) is used", exec_per_thread);
  if ((exec_per_thread_extension != NULL) && (exec_per_thread == NULL))
    m_critical("--exec-per-thread needs to be set when --exec-per-thread-extension (%s) is used", exec_per_thread_extension);

  gchar *tmpcmd = NULL;
  if (exec_per_thread != NULL)
  {
    exec_per_thread_cmd = g_strsplit(exec_per_thread, " ", 0);
    tmpcmd = g_find_program_in_path(exec_per_thread_cmd[0]);
    if (!tmpcmd)
      m_critical("%s was not found in PATH, use --exec-per-thread for non default locations", exec_per_thread_cmd[0]);
    exec_per_thread_cmd[0] = tmpcmd;
  }

  gchar *cmd = NULL;
  tmpcmd = g_find_program_in_path(ZSTD);
  if (!tmpcmd)
  {
    m_warning("%s was not found in PATH, use --exec-per-thread for non default locations", ZSTD);
  }
  else
  {
    zstd_decompress_cmd = g_strsplit(cmd = g_strdup_printf("%s -c -d", tmpcmd), " ", 0);
    g_free(tmpcmd);
    g_free(cmd);
  }

  tmpcmd = g_find_program_in_path(GZIP);
  if (!tmpcmd)
  {
    m_warning("%s was not found in PATH, use --exec-per-thread for non default locations", GZIP);
  }
  else
  {
    gzip_decompress_cmd = g_strsplit(cmd = g_strdup_printf("%s -c -d", tmpcmd), " ", 0);
    g_free(tmpcmd);
    g_free(cmd);
  }
}

// A SET statement without version comment, as in the header of the backups
// of the servers that are not MySQL-like (ClickHouse) and the variables of
// mydumper --header-set
gboolean is_plain_set_statement(const gchar *statement)
{
  while (g_ascii_isspace(*statement))
    statement++;
  return g_ascii_strncasecmp(statement, "SET ", 4) == 0;
}

gboolean should_ignore_set_statement(GString *data)
{
  if (skip_set_statements)
    return TRUE;
  gboolean r = FALSE;
  // Perf: Use data->len instead of strlen(data->str)
  gchar *from_equal = g_strstr_len(data->str, data->len, "=");
  if (from_equal && ignore_set_list)
  {
    *from_equal = '\0';
    gchar *var_name = g_strrstr(data->str, " ");
    var_name++;
    r = is_in_ignore_set_list(var_name);
    *from_equal = '=';
  }
  return r;
}

gchar *get_value(GKeyFile *kf, gchar *group, const gchar *_key)
{
  GError *error = NULL;
  gchar  *val = g_key_file_get_value(kf, group, _key, &error);
  if (error != NULL && error->code == G_KEY_FILE_ERROR_KEY_NOT_FOUND)
  {
    g_error_free(error);
    return NULL;
  }
  return g_strdup(val);
}

void execute_replication_commands(MYSQL *conn, gchar *statement, const gchar *message)
{
  m_query_warning(conn, "COMMIT", "COMMIT failed");
  guint      i;
  gchar    **line = g_strsplit(statement, ";\n", -1);
  MYSQL_RES *rest = NULL;
  MYSQL_ROW  row;
  for (i = 0; i < g_strv_length(line); i++)
  {
    if (strlen(line[i]) > 2)
    {
      GString *str = g_string_new(line[i]);
      g_string_append_c(str, ';');
      //       m_query_warning(conn, str->str, "Sending replication command: %s", str->str);

      rest = m_store_result(conn, str->str, m_warning, "Sending replication command: %s", message);
      if (rest)
      {
        while ((row = mysql_fetch_row(rest)))
        {
          g_message("%s", row[0]);
        }
        mysql_free_result(rest);
        rest = NULL;
      }
      while (mysql_next_result(conn) == 0)
      {
        rest = mysql_store_result(conn);
        if (rest)
        {
          while ((row = mysql_fetch_row(rest)))
          {
            g_message("%s", row[0]);
          }
          mysql_free_result(rest);
          rest = NULL;
        }
      }

      g_string_free(str, TRUE);
    }
  }
  g_strfreev(line);
  m_query_warning(conn, "START TRANSACTION", "START TRANSACTION failed");
}

// Prefix of the options of CHANGE MASTER / CHANGE REPLICATION SOURCE: the
// SOURCE_ names are only accepted since MySQL 8.0.23, so the servers that
// still use CHANGE MASTER (MySQL before 8.0.22 and MariaDB) need the MASTER_
// names
static const gchar *source_option_prefix()
{
  return g_strcmp0(change_replication_source, CHANGE_MASTER) == 0 ? "MASTER" : "SOURCE";
}

void build_change_source_for_traditional(GString *traditional_change_source, struct replication_statements *rs, gboolean _source_ssl, gchar *source_host, guint source_port, gchar *source_user, gchar *source_password, gchar *source_log_file, guint64 source_log_pos, gint _auto_position, gchar *source_gtid, gboolean _exec_reset_replica, gchar *channel_name, GString *other_parameters)
{
  const gchar *prefix = source_option_prefix();
  g_string_append(traditional_change_source, change_replication_source);
  g_string_append(traditional_change_source, " TO ");
  g_string_append_printf(traditional_change_source, "%s_PORT = %d", prefix, source_port);
  if (source_host)
    g_string_append_printf(traditional_change_source, ", %s_HOST = %s", prefix, source_host);
  if (source_user)
    g_string_append_printf(traditional_change_source, ", %s_USER = %s", prefix, source_user);
  if (source_password)
    g_string_append_printf(traditional_change_source, ", %s_PASSWORD = %s", prefix, source_password);
  if (source_log_file)
    g_string_append_printf(traditional_change_source, ", %s_LOG_FILE = %s", prefix, source_log_file);
  if (source_log_pos > 0)
    g_string_append_printf(traditional_change_source, ", %s_LOG_POS = %" G_GINT64_FORMAT, prefix, source_log_pos);
  if (other_parameters)
    g_string_append(traditional_change_source, other_parameters->str);

  if (_source_ssl)
    g_string_append_printf(traditional_change_source, ", %s_SSL = %d", prefix, _source_ssl);

  if (_auto_position >= 0)
    g_string_append_printf(traditional_change_source, ", %s_AUTO_POSITION = %d", prefix, _auto_position);

  if (!for_channel_incompatibility)
  {
    g_string_append(traditional_change_source, " FOR CHANNEL '");
    if (channel_name != NULL)
      g_string_append(traditional_change_source, channel_name);
    g_string_append(traditional_change_source, "';\n");
  }

  if (set_gtid_purge)
  {
    if (!rs->gtid_purge)
      rs->gtid_purge = g_string_new("");
    if (get_product() == SERVER_TYPE_MARIADB)
      g_string_append_printf(rs->gtid_purge, "%s;\nSET GLOBAL gtid_slave_pos=%s;\n", reset_replica, source_gtid);
    else
      g_string_append_printf(rs->gtid_purge, "%s;\nSET GLOBAL gtid_purged=%s;\n", reset_replica, source_gtid);
  }

  if (_exec_reset_replica)
  {
    if (!rs->reset_replica)
      rs->reset_replica = g_string_new("");

    g_string_append(rs->reset_replica, stop_replica);
    g_string_append(rs->reset_replica, ";\n");

    g_string_append(rs->reset_replica, reset_replica);
    if (source_control_command == TRADITIONAL)
    {
      g_string_append(rs->reset_replica, " ");
      if (_exec_reset_replica > 1)
        g_string_append(rs->reset_replica, "ALL ");
      if (channel_name != NULL)
        g_string_append_printf(rs->reset_replica, "FOR CHANNEL '%s'", channel_name);
    }
    g_string_append(rs->reset_replica, ";\n");
  }
}

void build_change_source_for_aws(GString *aws_change_source, struct replication_statements *rs, gboolean _source_ssl, gchar *source_host, guint source_port, gchar *source_user, gchar *source_password, gchar *source_log_file, guint64 source_log_pos, gint _auto_position, gchar *source_gtid)
{
  g_string_append(aws_change_source, change_replication_source);

  if (_auto_position > 0)
    g_string_append(aws_change_source, "_with_auto_position");

  g_string_append_printf(aws_change_source, "( %s, %d, %s, %s, ", source_host, source_port, source_user, source_password);

  if (_auto_position == 1)
    g_string_append_printf(aws_change_source, "%d, 0);\n", _source_ssl);
  else
    g_string_append_printf(aws_change_source, "%s, %" G_GINT64_FORMAT ", %d);\n", source_log_file, source_log_pos, _source_ssl);

  if (set_gtid_purge)
  {
    if (!rs->gtid_purge)
      rs->gtid_purge = g_string_new("");
    g_string_append_printf(rs->gtid_purge, "CALL mysql.rds_gtid_purged (%s);\n", source_gtid);
  }
}

void change_source(GKeyFile *kf, gchar *group, struct replication_statements *rs, struct replication_settings *rep_set)
{
  gchar   *val = NULL;
  guint    i = 0;
  gsize    len = 0;
  GError  *error = NULL;
  GString *other_parameters = g_string_new("");

  gchar **group_name = g_strsplit(group, ".", 2);
  gchar  *channel_name = g_strv_length(group_name) > 1 ? group_name[1] : NULL;
  gchar **keys = g_key_file_get_keys(kf, group, &len, &error);
  guint   _exec_change_source = 0, _exec_reset_replica = 0, _exec_start_replica = 0, _exec_start_replica_until = 0;

  gint     _auto_position = -1;
  gboolean _source_ssl = FALSE;
  gchar   *source_host = NULL;
  guint    source_port = 3306;
  gchar   *source_user = NULL;
  gchar   *source_password = NULL;
  gchar   *source_log_file = NULL;
  guint64  source_log_pos = 0;
  gchar   *source_gtid = NULL;

  for (i = 0; i < len; i++)
  {
    if (!(g_strcmp0(keys[i], "myloader_exec_reset_slave") && g_strcmp0(keys[i], "myloader_exec_reset_replica")))
    {
      _exec_reset_replica = g_ascii_strtoull(g_key_file_get_value(kf, group, keys[i], &error), NULL, 10);
    }
    else if (!(g_strcmp0(keys[i], "myloader_exec_change_master") && g_strcmp0(keys[i], "myloader_exec_change_source")))
    {
      if (g_ascii_strtoull(g_key_file_get_value(kf, group, keys[i], &error), NULL, 10) == 1)
        _exec_change_source = 1;
    }
    else if (!(g_strcmp0(keys[i], "myloader_exec_start_slave") && g_strcmp0(keys[i], "myloader_exec_start_replica")))
    {
      if (g_ascii_strtoull(g_key_file_get_value(kf, group, keys[i], &error), NULL, 10) == 1)
        _exec_start_replica = 1;
    }
    else if (!g_strcmp0(keys[i], "executed_gtid_set"))
    {
      source_gtid = g_key_file_get_value(kf, group, keys[i], &error);
    }
    else if (!g_ascii_strcasecmp(keys[i], "channel_name"))
    {
      channel_name = g_key_file_get_value(kf, group, keys[i], &error);
    }
    else
    {
      if (!g_ascii_strcasecmp(keys[i], "SOURCE_AUTO_POSITION"))
      {
        _auto_position = g_ascii_strtoull(g_key_file_get_value(kf, group, keys[i], &error), NULL, 10);
      }
      else if (!g_ascii_strcasecmp(keys[i], "SOURCE_SSL"))
      {
        _source_ssl = g_ascii_strtoull(g_key_file_get_value(kf, group, keys[i], &error), NULL, 10) > 0;
      }
      else if (!g_ascii_strcasecmp(keys[i], "SOURCE_HOST"))
      {
        source_host = g_key_file_get_value(kf, group, keys[i], &error);
      }
      else if (!g_ascii_strcasecmp(keys[i], "SOURCE_PORT"))
      {
        source_port = g_ascii_strtoull(g_key_file_get_value(kf, group, keys[i], &error), NULL, 10);
      }
      else if (!g_ascii_strcasecmp(keys[i], "SOURCE_USER"))
      {
        source_user = g_key_file_get_value(kf, group, keys[i], &error);
      }
      else if (!g_ascii_strcasecmp(keys[i], "SOURCE_PASSWORD"))
      {
        source_password = g_key_file_get_value(kf, group, keys[i], &error);
      }
      else if (!g_ascii_strcasecmp(keys[i], "SOURCE_LOG_FILE"))
      {
        source_log_file = g_key_file_get_value(kf, group, keys[i], &error);
      }
      else if (!g_ascii_strcasecmp(keys[i], "SOURCE_LOG_POS"))
      {
        source_log_pos = g_ascii_strtoull(g_key_file_get_value(kf, group, keys[i], &error), NULL, 10);
      }
      else
      {
        val = g_key_file_get_value(kf, group, keys[i], &error);
        if (val != NULL)
          g_string_append_printf(other_parameters, ", %s = %s", (gchar *)keys[i], val);
      }
    }
  }

  if (rep_set->enabled)
  {
    _exec_reset_replica = rep_set->exec_reset_replica;
    _exec_change_source = rep_set->exec_change_source;
    _exec_start_replica = rep_set->exec_start_replica;
    _source_ssl = rep_set->source_ssl;
    _auto_position = rep_set->auto_position;
    _exec_start_replica_until = rep_set->exec_start_replica_until;
  }

  g_assert((_exec_start_replica_until != 0 && (_exec_reset_replica == 0 && _exec_change_source == 0)) || (_exec_start_replica_until == 0));

  if (set_gtid_purge)
  {
    if (!rs->gtid_purge)
      rs->gtid_purge = g_string_new("");
    if (source_control_command == TRADITIONAL)
    {
      if (get_product() == SERVER_TYPE_MARIADB)
        g_string_append_printf(rs->gtid_purge, "%s;\nSET GLOBAL gtid_slave_pos=%s;\n", reset_replica, source_gtid);
      else
        g_string_append_printf(rs->gtid_purge, "%s;\nSET GLOBAL gtid_purged=%s;\n", reset_replica, source_gtid);
    }
    else
      g_string_append_printf(rs->gtid_purge, "CALL mysql.rds_gtid_purged (%s);\n", source_gtid);
  }
  if (_exec_reset_replica)
  {
    if (!rs->reset_replica)
      rs->reset_replica = g_string_new("");

    g_string_append(rs->reset_replica, stop_replica);
    g_string_append(rs->reset_replica, ";\n");

    g_string_append(rs->reset_replica, reset_replica);
    if (source_control_command == TRADITIONAL)
    {
      g_string_append(rs->reset_replica, " ");
      if (_exec_reset_replica > 1)
        g_string_append(rs->reset_replica, "ALL ");
      if (channel_name != NULL)
        g_string_append_printf(rs->reset_replica, "FOR CHANNEL '%s'", channel_name);
    }
    g_string_append(rs->reset_replica, ";\n");
  }

  if (_exec_start_replica_until)
  {
    if (!rs->start_replica_until)
      rs->start_replica_until = g_string_new("");
    g_string_append(rs->start_replica_until, stop_replica_sql_thread);
    if (source_control_command == TRADITIONAL)
    {
      g_string_append(rs->start_replica_until, " ");
      if (channel_name != NULL)
        g_string_append_printf(rs->start_replica_until, "FOR CHANNEL '%s'", channel_name);
    }
    g_string_append(rs->start_replica_until, ";\n");

    g_string_append(rs->start_replica_until, start_replica);
    g_string_append(rs->start_replica_until, " UNTIL ");
    if (source_gtid)
    {
      g_string_append_printf(rs->start_replica_until, "SQL_AFTER_GTIDS = %s", source_gtid);
    }
    else
    {
      g_string_append_printf(rs->start_replica_until, "%s_LOG_FILE = %s, %s_LOG_POS = %" G_GINT64_FORMAT, source_option_prefix(), source_log_file, source_option_prefix(), source_log_pos);
    }
    g_string_append(rs->start_replica_until, " FOR CHANNEL '");
    if (channel_name != NULL)
      g_string_append(rs->start_replica_until, channel_name);
    g_string_append(rs->start_replica_until, "';\n");
  }

  // SQL_AFTER_GTIDS
  if (_exec_change_source)
  {
    if (!rs->change_replication_source)
      rs->change_replication_source = g_string_new("");

    if (source_control_command == TRADITIONAL)
    {
      build_change_source_for_traditional(rs->change_replication_source, rs,
          _source_ssl, source_host, source_port, source_user, source_password, source_log_file,
          source_log_pos, _auto_position, source_gtid,
          _exec_reset_replica, channel_name, other_parameters);
    }
    else
    {  // AWS
      build_change_source_for_aws(rs->change_replication_source, rs,
          _source_ssl, source_host, source_port, source_user, source_password, source_log_file,
          source_log_pos, _auto_position, source_gtid);
    }
  }

  if (_exec_start_replica)
  {
    if (!rs->start_replica)
      rs->start_replica = g_string_new("");
    g_string_append(rs->start_replica, start_replica);
    g_string_append(rs->start_replica, ";\n");
  }

  if (source_control_command == TRADITIONAL)
    g_message("Change master will be executed for channel: %s", channel_name != NULL ? channel_name : "default channel");
}

gboolean m_filename_has_suffix(gchar const *str, gchar const *suffix)
{
  // Perf: Cache strlen results to avoid calling strlen 9x per invocation
  // This function is called for every file in dump directory (~750K+ files for 250K tables)
  gsize str_len = strlen(str);
  gsize suffix_len = strlen(suffix);

  if (has_exec_per_thread_extension(str))
  {
    gsize ext_len = strlen(exec_per_thread_extension);
    if (str_len > ext_len + suffix_len)
    {
      return g_strstr_len(&(str[str_len - ext_len - suffix_len]), str_len - ext_len, suffix) != NULL;
    }
    return FALSE;
  }
  else if (g_str_has_suffix(str, GZIP_EXTENSION))
  {
    gsize ext_len = strlen(GZIP_EXTENSION);
    if (str_len > ext_len + suffix_len)
    {
      return g_strstr_len(&(str[str_len - ext_len - suffix_len]), str_len - ext_len, suffix) != NULL;
    }
    return FALSE;
  }
  else if (g_str_has_suffix(str, ZSTD_EXTENSION))
  {
    gsize ext_len = strlen(ZSTD_EXTENSION);
    if (str_len > ext_len + suffix_len)
    {
      return g_strstr_len(&(str[str_len - ext_len - suffix_len]), str_len - ext_len, suffix) != NULL;
    }
    return FALSE;
  }
  return g_str_has_suffix(str, suffix);
}

static gboolean eval_table_filters_unlocked(char *db_name, char *table_name)
{
  if (tables)
  {
    if (!is_table_in_list(db_name, table_name, tables))
    {
      return FALSE;
    }
  }
  if (check_skiplist(db_name, table_name))
  {
    return FALSE;
  }
  return TRUE;
}

static gboolean get_database_table_from_filename_for_filter(const gchar *filename, gchar **database, gchar **table)
{
  *database = NULL;
  *table = NULL;

  if (filename == NULL)
    return FALSE;

  if (m_filename_has_suffix(filename, "-schema-view.sql"))
  {
    get_database_table_from_file(filename, "-schema-view", database, table);
  }
  else if (m_filename_has_suffix(filename, "-schema-sequence.sql"))
  {
    get_database_table_from_file(filename, "-schema-sequence", database, table);
  }
  else if (m_filename_has_suffix(filename, "-schema-triggers.sql"))
  {
    get_database_table_from_file(filename, "-schema-triggers", database, table);
  }
  else if (m_filename_has_suffix(filename, "-schema-routines.sql"))
  {
    get_database_table_from_file(filename, "-schema-routines", database, table);
  }
  else if (m_filename_has_suffix(filename, "-schema-events.sql"))
  {
    get_database_table_from_file(filename, "-schema-events", database, table);
  }
  else if (m_filename_has_suffix(filename, "-schema-post.sql"))
  {
    get_database_table_from_file(filename, "-schema-post", database, table);
  }
  else if (m_filename_has_suffix(filename, "-schema.sql"))
  {
    get_database_table_from_file(filename, "-schema", database, table);
  }
  else if (m_filename_has_suffix(filename, "-schema-create.sql"))
  {
    get_database_table_from_file(filename, "-schema-create", database, table);
  }
  else if (m_filename_has_suffix(filename, ".sql") || m_filename_has_suffix(filename, ".dat"))
  {
    gchar **split = g_strsplit(filename, ".", 4);
    if (g_strv_length(split) >= 2)
    {
      *database = g_strdup(split[0]);
      *table = g_strdup(split[1]);
    }
    g_strfreev(split);
  }

  return *database != NULL && *table != NULL;
}

gboolean eval_table(char *db_name, char *table_name, GMutex *mutex)
{
  gboolean matched = FALSE;

  if (table_name == NULL)
    g_error("Table name is null on eval_table()");

  g_mutex_lock(mutex);
  matched = eval_table_filters_unlocked(db_name, table_name);
  g_mutex_unlock(mutex);

  if (!matched)
    return FALSE;

  return eval_regex(db_name, table_name);
}

gboolean should_queue_filename(const gchar *filename, GMutex *mutex)
{
  gchar   *database = NULL;
  gchar   *table = NULL;
  gboolean matched = TRUE;

  if (filename == NULL)
    return FALSE;

  if (!strcmp(filename, "metadata"))
    return FALSE;

  if (!strcmp(filename, "all-schema-create-tablespace.sql"))
    return TRUE;

  // This avoids evaluating the filename at this point which increases performance
  // as there are not filters by table name
  if (tables == NULL && tables_skiplist_file == NULL && regex_list == NULL)
    return TRUE;

  if (get_database_table_from_filename_for_filter(filename, &database, &table))
    matched = eval_table(database, table, mutex);

  g_free(database);
  g_free(table);
  return matched;
}

void get_database_table_from_file(const gchar *filename, const char *sufix, gchar **database, gchar **table)
{
  gchar **split_filename = g_strsplit(filename, sufix, 0);
  gchar **split = g_strsplit(split_filename[0], ".", 0);
  g_strfreev(split_filename);
  guint count = g_strv_length(split);
  if (count > 2)
  {
    g_warning("We need to get the db and table name from the create table statement");
    return;
  }
  *table = g_strdup(split[1]);
  *database = g_strdup(split[0]);
  g_strfreev(split);
}

void refresh_table_list_without_table_hash_lock(struct configuration *conf, gboolean force)
{
  trace("refresh_table_list requested");
  if (force || g_atomic_int_dec_and_test(&refresh_table_list_counter))
  {
    trace("refresh_table_list granted");
    GList         *table_list = NULL;
    GList         *loading_table_list = NULL;
    GHashTableIter iter;
    gchar         *lkey;
    g_mutex_lock(conf->table_list_mutex);
    g_hash_table_iter_init(&iter, conf->table_hash);
    struct db_table *dbt = NULL;
    gboolean         _skip_table_sorting = skip_table_sorting || g_hash_table_size(conf->table_hash) > max_number_tables_to_sort_in_table_list;
    while (g_hash_table_iter_next(&iter, (gpointer *)&lkey, (gpointer *)&dbt))
    {
      //      if (skip_table_sorting || g_list_length(table_list) > max_number_tables_to_sort_in_table_list)
      trace("table_list inserting: %s", lkey);
      if (_skip_table_sorting)
      {
        table_list = g_list_prepend(table_list, dbt);
        table_lock(dbt);
        if (dbt->schema_state < DATA_DONE)
          loading_table_list = g_list_prepend(loading_table_list, dbt);
        table_unlock(dbt);
      }
      else
      {
        //        table_list=g_list_insert_sorted(table_list,dbt,&compare_dbt_short);
        table_list = g_list_prepend(table_list, dbt);
        table_lock(dbt);
        if (dbt->schema_state < DATA_DONE)
          // Perf: Use g_list_prepend (O(1)) instead of g_list_insert_sorted (O(n))
          // We'll sort the entire list once after the loop - O(n log n) total instead of O(n²)
          loading_table_list = g_list_prepend(loading_table_list, dbt);
        table_unlock(dbt);
      }
    }
    g_list_free(conf->table_list);
    conf->table_list = table_list;
    g_list_free(conf->loading_table_list);
    // Perf: Single O(n log n) sort instead of O(n²) insert_sorted in loop
    conf->loading_table_list = g_list_sort(loading_table_list, &compare_dbt_short);
    g_atomic_int_set(&refresh_table_list_counter, refresh_table_list_interval);
    g_mutex_unlock(conf->table_list_mutex);
  }
  else
  {
    trace("refresh_table_list denied");
  }
}

void refresh_table_list(struct configuration *conf)
{
  g_mutex_lock(conf->table_hash_mutex);
  refresh_table_list_without_table_hash_lock(conf, TRUE);
  g_mutex_unlock(conf->table_hash_mutex);
}

gboolean has_exec_per_thread_extension(const gchar *filename)
{
  return exec_per_thread_extension != NULL && g_str_has_suffix(filename, exec_per_thread_extension);
}

#define MAX_KEPT_FILES 64

// The files already open when myloader started: --exec-per-thread can read them,
// as in "openssl enc -d -pass fd:3"
static int   kept_files[MAX_KEPT_FILES];
static guint kept_files_len = 0;

static int max_open_files()
{
  // The limit can be of millions in a container
  long max = sysconf(_SC_OPEN_MAX);
  return max < 0 || max > 65536 ? 65536 : (int)max;
}

void initialize_kept_files()
{
  int max = max_open_files();
  for (int fd = STDERR_FILENO + 1; fd < max && kept_files_len < MAX_KEPT_FILES; fd++)
    if (fcntl(fd, F_GETFD) != -1)
      kept_files[kept_files_len++] = fd;
}

static void close_files(int first, int last)
{
  if (first > last)
    return;
#ifdef SYS_close_range
  if (syscall(SYS_close_range, first, last, 0) == 0)
    return;
#endif
  int max = max_open_files();
  for (int fd = first; fd <= last && fd < max; fd++)
    close(fd);
}

// Closes what myloader opened, as the connections to the server: in the child
// they would stay open, with their locks, for as long as it lives
static void close_inherited_files()
{
  int first = STDERR_FILENO + 1;
  for (guint i = 0; i < kept_files_len; i++)
  {
    close_files(first, kept_files[i] - 1);
    first = kept_files[i] + 1;
  }
  close_files(first, G_MAXINT);
}

// Opens a FIFO to write, once it has a reader. A blocking open() would wait
// forever if myloader ends before it reads the file
static int open_fifo_to_write(const gchar *fifo, pid_t parent)
{
  useconds_t wait = 100;
  int        fd = -1;
  while ((fd = open(fifo, O_WRONLY | O_NONBLOCK)) < 0)
  {
    if ((errno != ENXIO && errno != EINTR) || getppid() != parent)
      return -1;
    usleep(wait);
    if (wait < 10000)
      wait *= 2;
  }
  fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) & ~O_NONBLOCK);
  return fd;
}

int execute_file_per_thread(const gchar *sql_fn, gchar *sql_fn3, gchar **exec)
{
  pid_t parent = getpid();
  int   childpid = fork();
  if (!childpid)
  {
    // Other threads may hold any lock: only async-signal-safe functions here
    close_inherited_files();
    int in = open(sql_fn, O_RDONLY);
    int out = open_fifo_to_write(sql_fn3, parent);
    if (in < 0 || out < 0)
      _exit(127);
    dup2(in, STDIN_FILENO);
    dup2(out, STDOUT_FILENO);
    if (in > STDERR_FILENO)
      close(in);
    if (out > STDERR_FILENO)
      close(out);
    execv(exec[0], exec);
    _exit(127);
  }
  if (childpid < 0)
    m_critical("Not able to start the command that reads %s: %s", sql_fn, strerror(errno));
  return childpid;
}

gboolean get_command_and_basename(gchar *filename, gchar ***command, gchar **basename)
{
  int len = 0;
  if (has_exec_per_thread_extension(filename))
  {
    *command = exec_per_thread_cmd;
    len = strlen(exec_per_thread_extension);
  }
  else if (g_str_has_suffix(filename, ZSTD_EXTENSION))
  {
    *command = zstd_decompress_cmd;
    len = strlen(ZSTD_EXTENSION);
  }
  else if (g_str_has_suffix(filename, GZIP_EXTENSION))
  {
    *command = gzip_decompress_cmd;
    len = strlen(GZIP_EXTENSION);
  }
  else
  {
    goto avoid_command_check;
  }

  if (!*command)
    m_critical("We don't have a command for extension on file %s", filename);

avoid_command_check:
  if (len != 0)
  {
    gchar *dotpos = &(filename[strlen(filename)]) - len;
    *dotpos = '\0';
    *basename = g_strdup(filename);
    *dotpos = '.';
    return TRUE;
  }
  *basename = g_strdup(filename);
  return FALSE;
}

void initialize_thread_data(struct thread_data *td, struct configuration *conf, enum thread_states status, guint thread_id, struct db_table *dbt)
{
  td->conf = conf;
  td->status = status;
  td->thread_id = thread_id;
  //  td->connection_data.current_database=NULL;
  td->granted_connections = 0;
  td->dbt = dbt;
  //  td->use_database=NULL;
}

char *show_warnings_if_possible(MYSQL *conn)
{
  if (!show_warnings)
    return NULL;
  MYSQL_RES *result = m_store_result(conn, "SHOW WARNINGS", m_critical, "Error on SHOW WARNINGS", NULL);
  if (!result)
    return NULL;
  GString  *_error = g_string_new("");
  MYSQL_ROW row = mysql_fetch_row(result);
  while (row)
  {
    g_string_append(_error, row[2]);
    g_string_append(_error, "\n");
    row = mysql_fetch_row(result);
  }
  return g_string_free(_error, FALSE);
}

// #932: system_versioning_insert_history, which allows to restore the
// history of the system-versioned tables, exists since MariaDB 10.11
gboolean target_supports_insert_history()
{
  return get_product() == SERVER_TYPE_MARIADB && (get_major() > 10 || (get_major() == 10 && get_secondary() >= 11));
}
