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
*/

#ifndef _src_myloader_myloader_checkpoint_h
#define _src_myloader_myloader_checkpoint_h

#include <glib.h>
#include <mysql.h>

/* --checkpoint: the restore progress is kept in a table on the target server.
 * The lines of a data file are recorded by the transaction that loads them,
 * so nothing has to be written when the restore dies, and --resume skips what
 * the checkpoint holds. */

#define CHECKPOINT_STARTED 'B'     /* a restore started, before it creates anything */
#define CHECKPOINT_RANGE 'R'       /* lines of a data file already committed */
#define CHECKPOINT_FILE 'F'        /* data file completely restored */
#define CHECKPOINT_TABLE 'T'       /* table created */
#define CHECKPOINT_INDEXES 'I'     /* secondary indexes created */
#define CHECKPOINT_CONSTRAINTS 'C' /* constraints created */
#define CHECKPOINT_DATA 'D'        /* every data file of the table restored */
#define CHECKPOINT_COMPLETED 'X'   /* the whole restore completed */
#define CHECKPOINT_SESSION 'S'     /* connection id of a restore connection */

enum checkpoint_table_state
{
  CHECKPOINT_TABLE_MISSING,
  CHECKPOINT_TABLE_TRANSACTIONAL,
  CHECKPOINT_TABLE_NOT_TRANSACTIONAL
};

extern gboolean checkpoint;
extern gchar   *checkpoint_database;

void                        checkpoint_initialize(void);
gboolean                    checkpoint_resuming(void);
gboolean                    checkpoint_object_done(gchar kind, const gchar *database, const gchar *name);
void                        checkpoint_mark_object_done(gchar kind, const gchar *database, const gchar *name);
gboolean                    checkpoint_file_done(const gchar *filename);
void                        checkpoint_mark_file_done(const gchar *filename);
gboolean                    checkpoint_file_has_lines(const gchar *filename);
gboolean                    checkpoint_line_committed(const gchar *filename, guint line);
void                        checkpoint_append_lines(MYSQL *conn, GString *pending, const gchar *filename, guint line_from, guint line_to);
GString                    *checkpoint_build_insert(GString *pending);
gboolean                    checkpoint_resume_ddl(const gchar *database, GString *statements);
enum checkpoint_table_state checkpoint_table_state(const gchar *database, const gchar *table);
void                        checkpoint_unmark_object(gchar kind, const gchar *database, const gchar *name);
void                        checkpoint_register_connection(gulong connection_id);
void                        checkpoint_finish(gboolean success);

#endif
