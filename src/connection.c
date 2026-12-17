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

    Authors:        Aaron Brady, Shopify (insom)
*/

#include <glib.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "common.h"

#include "config.h"
#include "connection.h"
#include "server_detect.h"
#include "logging.h"

char                    *hostname = NULL;
char                    *username = NULL;
char                    *password = NULL;
char                    *socket_path = NULL;
guint                    port = 0;
gboolean                 askPassword = FALSE;
char                    *protocol_str = NULL;
enum mysql_protocol_type protocol = MYSQL_PROTOCOL_DEFAULT;
static gint              print_connection_details = 1;
gboolean                 local_infile = FALSE;
const gchar             *default_connection_database = INFORMATION_SCHEMA;

#ifdef WITH_SSL
char    *key = NULL;
char    *cert = NULL;
char    *ca = NULL;
char    *capath = NULL;
char    *cipher = NULL;
char    *tls_version = NULL;
gboolean ssl = FALSE;
gchar   *ssl_mode = NULL;
#endif

gboolean compress_protocol = FALSE;
gboolean enable_cleartext_plugin = FALSE;

#if defined(HAVE_MY_BOOL)
my_bool enable_cleartext = 1;
#else
bool enable_cleartext = 1;
#endif

gboolean connection_arguments_callback(const gchar *option_name, const gchar *value, gpointer data, GError **error)
{
  *error = NULL;
  (void)data;
  if (g_strstr_len(option_name, 10, "--protocol"))
  {
    if (g_strstr_len(value, 3, "tcp"))
    {
      protocol = MYSQL_PROTOCOL_TCP;
      return TRUE;
    }
    if (g_strstr_len(value, 6, "socket"))
    {
      protocol = MYSQL_PROTOCOL_SOCKET;
      return TRUE;
    }
  }
  return FALSE;
}

GOptionEntry connection_entries[] = {
    {"host", 'h', 0, G_OPTION_ARG_STRING, &hostname, "The host to connect to",
        NULL},
    {"user", 'u', 0, G_OPTION_ARG_STRING, &username,
        "Username with the necessary privileges", NULL},
    {"password", 'p', 0, G_OPTION_ARG_STRING, &password, "User password", NULL},
    {"default-connection-database", 0, 0, G_OPTION_ARG_STRING, &default_connection_database,
        "Set the database name to connect to. Default: INFORMATION_SCHEMA", NULL},
    {"ask-password", 'a', 0, G_OPTION_ARG_NONE, &askPassword,
        "Prompt For User password", NULL},
    {"port", 'P', 0, G_OPTION_ARG_INT, &port, "TCP/IP port to connect to",
        NULL},
    {"socket", 'S', 0, G_OPTION_ARG_STRING, &socket_path,
        "UNIX domain socket file to use for connection", NULL},
    {"protocol", 0, 0, G_OPTION_ARG_CALLBACK, &connection_arguments_callback,
        "The protocol to use for connection (tcp, socket)", NULL},
    {"compress-protocol", 'C', 0, G_OPTION_ARG_NONE, &compress_protocol,
        "Use compression on the MySQL connection", NULL},
#ifdef WITH_SSL
    {"ssl", 0, 0, G_OPTION_ARG_NONE, &ssl, "Connect using SSL", NULL},
    {"ssl-mode", 0, 0, G_OPTION_ARG_STRING, &ssl_mode,
#ifdef LIBMARIADB
        "Desired security state of the connection to the server: REQUIRED, VERIFY_IDENTITY", NULL},
#else
        "Desired security state of the connection to the server: DISABLED, PREFERRED, REQUIRED, VERIFY_CA, VERIFY_IDENTITY", NULL},
#endif
    {"key", 0, 0, G_OPTION_ARG_STRING, &key, "The path name to the key file",
        NULL},
    {"cert", 0, 0, G_OPTION_ARG_STRING, &cert,
        "The path name to the certificate file", NULL},
    {"ca", 0, 0, G_OPTION_ARG_STRING, &ca,
        "The path name to the certificate authority file", NULL},
    {"capath", 0, 0, G_OPTION_ARG_STRING, &capath,
        "The path name to a directory that contains trusted SSL CA certificates "
        "in PEM format",
        NULL},
    {"cipher", 0, 0, G_OPTION_ARG_STRING, &cipher,
        "A list of permissible ciphers to use for SSL encryption", NULL},
    {"tls-version", 0, 0, G_OPTION_ARG_STRING, &tls_version,
        "Which protocols the server permits for encrypted connections", NULL},
#endif
    {"enable-cleartext-plugin", 0, 0, G_OPTION_ARG_NONE, &enable_cleartext_plugin,
        "Enable the clear text authentication plugin which is disable by default.", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

gchar       *connection_defaults_file = NULL;
const gchar *connection_default_file_group = NULL;
const gchar *program_name = NULL;

void set_connection_defaults_file_and_group(gchar *cdf, const gchar *group)
{
  connection_defaults_file = cdf;
  connection_default_file_group = group;
}

void initialize_connection(const gchar *app)
{
  program_name = app;
  set_names_statement = set_names_statement_template(set_names_in_conn_by_default);
}

void initialize_connection_socket_dir(gchar *current_dir)
{
  if (socket_path && socket_path[0] != '/')
  {
    gchar *tmp_socket_path = socket_path;
    socket_path = g_strdup_printf("%s/%s", current_dir, tmp_socket_path);
  }
}

GOptionGroup *load_connection_entries(GOptionContext *context)
{
  GOptionGroup *connection_group =
      g_option_group_new("connectiongroup", "Connection Options", "connection", NULL, NULL);
  g_option_group_add_entries(connection_group, connection_entries);
  g_option_context_add_group(context, connection_group);
  return connection_group;
}

#ifdef WITH_SSL
static void check_pem_exists(const char *filename, const char *option)
{
  if (!filename)
    m_critical("SSL required option missing: %s\n", option);
  else if (!g_file_test(filename, G_FILE_TEST_EXISTS))
    m_critical("%s file does not exist: %s\n", option, filename);
}

static void check_capath(const char *path)
{
  if (!g_file_test(path, G_FILE_TEST_IS_DIR))
    m_critical("capath is not directory: %s\n", path);
}
#endif

static void m_options(MYSQL *conn, enum mysql_option option, gboolean arg_b, const void *arg_v)
{
  if (arg_b)
  {
    if (mysql_options(conn, option, arg_v))
      m_error("mysql_options() failed: %s\n", mysql_error(conn));
  }
}

void configure_connection(MYSQL *conn)
{
  m_options(conn, MYSQL_READ_DEFAULT_FILE, connection_defaults_file != NULL, connection_defaults_file);
  m_options(conn, MYSQL_READ_DEFAULT_GROUP, connection_default_file_group != NULL, connection_default_file_group);

  m_options(conn, MYSQL_OPT_LOCAL_INFILE, local_infile, NULL);

  mysql_options4(conn, MYSQL_OPT_CONNECT_ATTR_ADD, "program_name", program_name);
  gchar *version = g_strdup_printf("Release %s", VERSION);
  mysql_options4(conn, MYSQL_OPT_CONNECT_ATTR_ADD, "app_version", version);
  g_free(version);

  m_options(conn, MYSQL_OPT_COMPRESS, compress_protocol, NULL);
  m_options(conn, MYSQL_OPT_PROTOCOL, protocol != MYSQL_PROTOCOL_DEFAULT, &protocol);

#ifdef WITH_SSL
#ifdef LIBMARIADB
  my_bool enable = ssl_mode != NULL;
  if (ssl_mode)
  {
    if (g_ascii_strncasecmp(ssl_mode, "REQUIRED", 16) == 0)
    {
      m_options(conn, MYSQL_OPT_SSL_ENFORCE, TRUE, &enable);
      if (key || cert)
      {
        check_pem_exists(key, "key");
        check_pem_exists(cert, "cert");
      }
    }
    else if (g_ascii_strncasecmp(ssl_mode, "VERIFY_IDENTITY", 16) == 0)
    {
      m_options(conn, MYSQL_OPT_SSL_VERIFY_SERVER_CERT, TRUE, &enable);
      if (capath)
        check_capath(capath);
      else
        check_pem_exists(ca, "ca");
    }
    else
    {
      m_critical("Unsupported ssl-mode specified: %s\n", ssl_mode);
    }
  }
#else
  unsigned int i;
  if (ssl)
    i = SSL_MODE_REQUIRED;
  if (ssl_mode)
  {
    if (g_ascii_strncasecmp(ssl_mode, "DISABLED", 16) == 0)
      i = SSL_MODE_DISABLED;
    else if (g_ascii_strncasecmp(ssl_mode, "PREFERRED", 16) == 0)
    {
      i = SSL_MODE_PREFERRED;
      if (key || cert)
      {
        check_pem_exists(key, "key");
        check_pem_exists(cert, "cert");
      }
    }
    else if (g_ascii_strncasecmp(ssl_mode, "REQUIRED", 16) == 0)
    {
      i = SSL_MODE_REQUIRED;
      if (key || cert)
      {
        check_pem_exists(key, "key");
        check_pem_exists(cert, "cert");
      }
    }
    else if (g_ascii_strncasecmp(ssl_mode, "VERIFY_CA", 16) == 0)
    {
      i = SSL_MODE_VERIFY_CA;
      if (capath)
        check_capath(capath);
      else
        check_pem_exists(ca, "ca");
    }
    else if (g_ascii_strncasecmp(ssl_mode, "VERIFY_IDENTITY", 16) == 0)
    {
      i = SSL_MODE_VERIFY_IDENTITY;
      if (capath)
        check_capath(capath);
      else
        check_pem_exists(ca, "ca");
    }
    else
      m_critical("Unsupported ssl-mode specified: %s\n", ssl_mode);
  }
  m_options(conn, MYSQL_OPT_SSL_MODE, ssl_mode || ssl, &i);
#endif  // LIBMARIADB
  m_options(conn, MYSQL_OPT_SSL_KEY, key != NULL, key);
  m_options(conn, MYSQL_OPT_SSL_CERT, cert != NULL, cert);
  m_options(conn, MYSQL_OPT_SSL_CA, ca != NULL, ca);
  m_options(conn, MYSQL_OPT_SSL_CAPATH, capath != NULL, capath);
  m_options(conn, MYSQL_OPT_SSL_CIPHER, cipher != NULL, cipher);
  m_options(conn, MYSQL_OPT_TLS_VERSION, tls_version != NULL, tls_version);
#endif

  if (!hostname)
    hostname = getenv("MYSQL_HOST");

  if (!port)
  {
    char *p = getenv("MYSQL_TCP_PORT");
    port = p ? atoi(p) : 0;
  }

  m_options(conn, MYSQL_ENABLE_CLEARTEXT_PLUGIN, enable_cleartext_plugin, &enable_cleartext);
}

/* One line with the settings the connection really uses (as resolved by the
 * client library, defaults files included) and one with the server. The
 * password is never printed: only whether one was given. */
void g_message_connection_details_once(MYSQL *conn)
{
  if (!g_atomic_int_dec_and_test(&print_connection_details))
  {
    return;
  }
  const gchar *host_info = mysql_get_host_info(conn);
  const gchar *via = host_info ? g_strstr_len(host_info, -1, " via ") : NULL;
  const gchar *protocol_name = via ? via + 5 : NULL;
  if (!protocol_name)
  {
    switch (protocol)
    {
      case MYSQL_PROTOCOL_TCP:
        protocol_name = "TCP/IP";
        break;
      case MYSQL_PROTOCOL_SOCKET:
        protocol_name = "UNIX socket";
        break;
      default:
        protocol_name = "default";
    }
  }
  gboolean is_socket = g_strstr_len(protocol_name, -1, "socket") != NULL;

  GString *line = g_string_sized_new(128);
  g_string_append_printf(line, "Connection: host=%s", conn->host ? conn->host : (hostname ? hostname : "localhost"));
  if (is_socket)
    g_string_append_printf(line, " socket=%s", conn->unix_socket ? conn->unix_socket : (socket_path ? socket_path : "default"));
  else
    g_string_append_printf(line, " port=%u", conn->port ? conn->port : port);
  g_string_append_printf(line, " user=%s protocol=%s", conn->user ? conn->user : (username ? username : ""), protocol_name);
#ifdef WITH_SSL
  const gchar *ssl_cipher = mysql_get_ssl_cipher(conn);
  g_string_append_printf(line, " ssl-mode=%s ssl=%s", ssl_mode ? ssl_mode : (ssl ? "REQUIRED" : "default"), ssl_cipher ? ssl_cipher : "off");
#else
  g_string_append(line, " ssl=off");
#endif
  gboolean has_password = password || askPassword || (conn->passwd && conn->passwd[0]);
  g_string_append_printf(line, " password=%s", has_password ? "yes" : "no");
  m_message_always("connection", "%s", line->str);
  m_message_always("connection", "Server: %s %s", get_product_name(), mysql_get_server_info(conn));
  g_string_free(line, TRUE);
}

/* A monitor must not hold cleanup indefinitely or exit the process on reconnect failure. */
gboolean m_connect_with_timeout(MYSQL *conn, guint timeout)
{
  configure_connection(conn);
  if (mysql_options(conn, MYSQL_OPT_CONNECT_TIMEOUT, &timeout) ||
      mysql_options(conn, MYSQL_OPT_READ_TIMEOUT, &timeout) ||
      mysql_options(conn, MYSQL_OPT_WRITE_TIMEOUT, &timeout))
    return FALSE;
  return mysql_real_connect(conn, hostname, username, password, default_connection_database, port, socket_path, 0) != NULL;
}

void m_connect(MYSQL *conn)
{
  configure_connection(conn);
  if (!mysql_real_connect(conn, hostname, username, password, default_connection_database, port,
          socket_path, 0))
  {
    if (machine_log_json_enabled())
    {
      gchar *mysql_errno_text = g_strdup_printf("%u", mysql_errno(conn));
      gchar *port_text = g_strdup_printf("%u", port);
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_CRITICAL,
          "MESSAGE", "Error connection to database",
          "EVENT", "mysql_connect",
          "PHASE", "startup",
          "STATUS", "failed",
          "MYSQL_ERRNO", mysql_errno_text,
          "SQLSTATE", mysql_sqlstate(conn),
          "RETRYABLE", "true",
          "FATAL", "true",
          "HOST", hostname != NULL ? hostname : "",
          "PORT", port_text,
          NULL);
      g_free(mysql_errno_text);
      g_free(port_text);
    }
    m_critical("Error connection to database: %s", mysql_error(conn));
  }
  // print_connection_details_once();

  //  if (set_names_statement)
  // ClickHouse strings are bytes, and it takes the /*!40101 ...*/ statement as
  // a comment: an empty query, which fails. The connection is checked as the
  // first one is made before server_detect().
  if (!g_strrstr(mysql_get_server_info(conn), "ClickHouse"))
    m_query_warning(conn, set_names_statement, "Not able to execute SET NAMES statement at connect", NULL);
}

void hide_password(int argc, char *argv[])
{
  if (password != NULL)
  {
    int i = 1;
    for (i = 1; i < argc; i++)
    {
      gchar *p = g_strstr_len(argv[i], -1, password);
      if (p != NULL)
      {
        strncpy(p, "XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX", strlen(password));
      }
    }
  }
}

char *passwordPrompt(void)
{
  char *p;
  p = getpass("Enter MySQL Password: ");

  return p;
}

void ask_password()
{
  // prompt for password if it's NULL
  if (sizeof(password) == 0 || (password == NULL && askPassword))
  {
    password = passwordPrompt();
  }
}

void print_connection_help()
{
  print_string("host", hostname);
  print_string("user", username);
  print_string("password", password);
  print_string("default-connection-database", default_connection_database);
  print_bool("ask-password", askPassword);
  print_int("port", port, port == 0);
  print_string("socket", socket_path);
  print_string("protocol", protocol_str);
  print_bool("compress-protocol", compress_protocol);
#ifdef WITH_SSL
  print_bool("ssl", ssl);
  print_string("ssl-mode", ssl_mode);
  print_string("key", key);
  print_string("cert", cert);
  print_string("ca", ca);
  print_string("capath", capath);
  print_string("cipher", cipher);
  print_string("tls-version", tls_version);
#endif
  print_bool("enable-cleartext-plugin", enable_cleartext_plugin);
}
