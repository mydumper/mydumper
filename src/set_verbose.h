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

#ifndef _src_set_verbose_h
#define _src_set_verbose_h

void set_verbose(guint verbosity);
void set_debug();
void apply_debug_option();
void free_log_handlers();

#endif
