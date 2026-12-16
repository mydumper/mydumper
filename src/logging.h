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

    Authors: Domas Mituzas, Facebook ( domas at fb dot com )
        Mark Leith, Oracle Corporation (mark dot leith at oracle dot com)
        Andrew Hutchings, MariaDB Foundation (andrew at mariadb dot org)
*/

#ifndef _src_logging_h
#define _src_logging_h

// variables
extern gchar *logfile;
extern FILE  *logoutfile;

// functions
void no_log(const gchar *log_domain, GLogLevelFlags log_level, const gchar *message, gpointer user_data);

void write_log_file(const gchar *log_domain, GLogLevelFlags log_level, const gchar *message, gpointer user_data);

void  configure_log_output(guint verbosity);
void  machine_log_event(const gchar *log_domain, GLogLevelFlags log_level, ...);
guint machine_log_warning_count_get(void);
void  m_message_always(const gchar *event, const gchar *format, ...) G_GNUC_PRINTF(2, 3);

#endif
