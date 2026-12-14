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

/* --checkpoint-file: the restore progress is appended to a file, each step
 * after it is committed, so --resume can continue after a crash. A data file
 * committed but not recorded yet is loaded again with INSERT IGNORE. */

#define CHECKPOINT_DEFAULT_FILENAME "myloader-checkpoint"

#define CHECKPOINT_CREATING 'P'    /* table about to be created */
#define CHECKPOINT_TABLE 'T'       /* table created */
#define CHECKPOINT_FILE 'F'        /* data file restored */
#define CHECKPOINT_DATA 'D'        /* every data file of the table restored */
#define CHECKPOINT_INDEXES 'I'     /* secondary indexes created */
#define CHECKPOINT_CONSTRAINTS 'C' /* constraints created */
#define CHECKPOINT_RESET 'R'       /* the table is restored again: its earlier records are void */

enum checkpoint_table_state
{
  CHECKPOINT_TABLE_MISSING,
  // INSERT IGNORE skips the rows already restored
  CHECKPOINT_TABLE_SAFE,
  // no primary or unique key, or not transactional: it must be restored again
  CHECKPOINT_TABLE_UNSAFE
};

extern gboolean checkpoint;

gboolean                    checkpoint_set_file(const gchar *value);
void                        checkpoint_set_backup_id(const gchar *metadata);
void                        checkpoint_initialize(void);
gboolean                    checkpoint_resuming(void);
gboolean                    checkpoint_object_done(gchar kind, const gchar *database, const gchar *table);
void                        checkpoint_mark_object_done(gchar kind, const gchar *database, const gchar *table);
gboolean                    checkpoint_file_done(const gchar *filename);
void                        checkpoint_mark_file_done(const gchar *database, const gchar *table, const gchar *filename);
void                        checkpoint_reset_table(const gchar *database, const gchar *table);
enum checkpoint_table_state checkpoint_table_state(const gchar *database, const gchar *table);
gboolean                    checkpoint_resume_ddl(const gchar *database, GString *statements);
gboolean                    checkpoint_table_creating(const gchar *database, const gchar *table);
void                        checkpoint_finish(gboolean success);

#endif
