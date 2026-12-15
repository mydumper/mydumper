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

#ifndef _src_myloader_myloader_mysqldump_h
#define _src_myloader_myloader_mysqldump_h

#include <stdio.h>

// Splits the SQL dump read from in (myloader --mysqldump --stream) into the
// files that mydumper writes, in directory, and pushes them to the loader
void process_mysqldump_stream(FILE *in);

#endif
