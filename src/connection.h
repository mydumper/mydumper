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

    Authors: Aaron Brady, Shopify (insom)
*/

#ifndef _src_connection_h
#define _src_connection_h

#include <mysql.h>

#define INFORMATION_SCHEMA "INFORMATION_SCHEMA"

void          initialize_connection_socket_dir(gchar *current_dir);
void          initialize_connection(const gchar *app);
void          set_connection_defaults_file_and_group(gchar *cdf, const gchar *group);
void          m_connect(MYSQL *conn);
gboolean      m_connect_with_timeout(MYSQL *conn, guint timeout);
void          hide_password(int argc, char *argv[]);
void          ask_password();
void          print_connection_help();
GOptionGroup *load_connection_entries(GOptionContext *context);
void          g_message_connection_details_once(MYSQL *conn);
extern char  *hostname;

#endif
