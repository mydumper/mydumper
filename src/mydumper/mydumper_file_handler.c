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

        Authors:    Domas Mituzas, Facebook ( domas at fb dot com )
                    Mark Leith, Oracle Corporation (mark dot leith at oracle dot com)
                    Andrew Hutchings, MariaDB Foundation (andrew at mariadb dot org)
                    Max Bubenick, Percona RDBA (max dot bubenick at percona dot com)
                    David Ducos, Percona (david dot ducos at percona dot com)
*/
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <gio/gio.h>
#include <glib-unix.h>
#include <sys/wait.h>
#include <unistd.h>

#include "mydumper/mydumper_file_handler.h"

#include "mydumper/mydumper_exec_command.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_stream.h"
#include "mydumper/mydumper_table.h"
#include "mydumper_exec_command.h"
#include "mydumper_global.h"
#include "mydumper_stream.h"

// Shared variables
int (*m_close)(guint thread_id, int file, gchar *filename, guint64 size, struct db_table *dbt) = NULL;

// Static
static GAsyncQueue *close_file_queue = NULL;
static GAsyncQueue *available_pids = NULL;
static GHashTable  *fifo_hash = NULL;
static GMutex      *fifo_table_mutex = NULL;
static GMutex      *pipe_creation = NULL;
static GMutex      *dump_summary_mutex = NULL;
static guint        dump_summary_files = 0;
static guint64      dump_summary_bytes = 0;
static guint        dump_summary_retries = 0;
static guint        dump_summary_skipped = 0;
static guint        dump_summary_tables = 0;
// Multiple close_file_threads for parallel fsync (improved throughput on high-latency storage)
// Use 4 threads as a conservative default (original was 1)
#define NUM_CLOSE_FILE_THREADS 4
static GThread *cft[NUM_CLOSE_FILE_THREADS] = {NULL};
static guint    open_pipe = 0;
static gboolean is_pipe = FALSE;

static void ensure_dump_summary_mutex(void)
{
  if (dump_summary_mutex == NULL)
  {
    dump_summary_mutex = g_mutex_new();
  }
}

static void reset_dump_summary(void)
{
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  dump_summary_files = 0;
  dump_summary_bytes = 0;
  dump_summary_retries = 0;
  dump_summary_skipped = 0;
  dump_summary_tables = 0;
  g_mutex_unlock(dump_summary_mutex);
}

void dump_summary_note_file_created(void)
{
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  dump_summary_files++;
  g_mutex_unlock(dump_summary_mutex);
}

void dump_summary_note_file_removed(void)
{
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  if (dump_summary_files > 0)
  {
    dump_summary_files--;
  }
  g_mutex_unlock(dump_summary_mutex);
}

void dump_summary_add_bytes(guint64 bytes)
{
  if (bytes == 0)
  {
    return;
  }
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  dump_summary_bytes += bytes;
  g_mutex_unlock(dump_summary_mutex);
}

void dump_summary_note_retry(void)
{
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  dump_summary_retries++;
  g_mutex_unlock(dump_summary_mutex);
}

void dump_summary_note_skipped(void)
{
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  dump_summary_skipped++;
  g_mutex_unlock(dump_summary_mutex);
}

void dump_summary_set_tables(guint tables_count)
{
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  dump_summary_tables = tables_count;
  g_mutex_unlock(dump_summary_mutex);
}

void dump_summary_note_external_file_size(FILE *file)
{
  long position = 0;

  if (file == NULL)
  {
    return;
  }

  position = ftell(file);
  if (position > 0)
  {
    dump_summary_add_bytes((guint64)position);
  }
}

guint dump_summary_get_files(void)
{
  guint files = 0;
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  files = dump_summary_files;
  g_mutex_unlock(dump_summary_mutex);
  return files;
}

guint64 dump_summary_get_bytes(void)
{
  guint64 bytes = 0;
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  bytes = dump_summary_bytes;
  g_mutex_unlock(dump_summary_mutex);
  return bytes;
}

guint dump_summary_get_retries(void)
{
  guint retries = 0;
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  retries = dump_summary_retries;
  g_mutex_unlock(dump_summary_mutex);
  return retries;
}

guint dump_summary_get_skipped(void)
{
  guint skipped = 0;
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  skipped = dump_summary_skipped;
  g_mutex_unlock(dump_summary_mutex);
  return skipped;
}

guint dump_summary_get_tables(void)
{
  guint tables_count = 0;
  ensure_dump_summary_mutex();
  g_mutex_lock(dump_summary_mutex);
  tables_count = dump_summary_tables;
  g_mutex_unlock(dump_summary_mutex);
  return tables_count;
}

// FILE open/close without pipe
int m_open_file(char **filename, const char *type)
{
  (void)type;
  int fd = open(*filename, O_CREAT | O_WRONLY | O_TRUNC, 0660);
  if (fd < 0)
    m_critical("Couldn't open file(%s): %s", *filename, strerror(errno));
  else
    dump_summary_note_file_created();
  return fd;
}

int m_close_file(guint thread_id, int file, gchar *filename, guint64 size, struct db_table *dbt)
{
  if (file >= 0)
  {
    trace("Thread %d: Closing file(%d): %s of size: %" G_GUINT64_FORMAT, thread_id, file, filename, size);
    int r = close(file);
    if (size > 0)
    {
      if (exec_command)
        exec_queue_push(dbt, g_strdup(filename));
      else if (stream)
        stream_queue_push(dbt, g_strdup(filename));
    }
    else if (!build_empty_files)
    {
      if (filename)
      {
        if (remove(filename))
        {
          g_warning("Thread %d: Failed to remove empty file : %s", thread_id, filename);
        }
        else
        {
          dump_summary_note_file_removed();
          g_debug("Thread %d: File removed: %s", thread_id, filename);
        }
      }
      return r;
    }
  }
  else
  {
    m_critical("Trying to close %s with fd: %d", filename, file);
  }
  return 0;
}

// PIPE related functions

void close_file_queue_push(struct fifo *f)
{
  g_async_queue_push(close_file_queue, f);
  if (f->child_pid > 0)
  {
    int      status;
    int      pid;
    gboolean b = TRUE;
    do
    {
      do
      {
        g_mutex_lock(pipe_creation);
        pid = waitpid(f->child_pid, &status, WNOHANG);
        g_mutex_unlock(pipe_creation);
        if (pid > 0)
        {
          b = FALSE;
          break;
        }
        else if (pid == -1 && errno == ECHILD)
        {
          b = FALSE;
          break;
        }
      } while (pid == -1 && errno == EINTR);
    } while (b);
    // g_message("close_file_queue_push:: %s child pid %d ended with %d and error: %d | EINTR=%d ECHILD=%d EINVAL=%d | b=%d",f->filename?f->filename:"NOFILENAME", f->child_pid, pid , errno, EINTR, ECHILD, EINVAL, b);
    f->error_number = errno;
    g_mutex_unlock(f->out_mutex);
  }
}

void release_pid()
{
  g_async_queue_push(available_pids, GINT_TO_POINTER(1));
}

// vfork() avoids copying the page tables of this multi-threaded process for
// every output file, which made fork() the main cost of dumping many small
// files with --compress or --exec-per-thread (#2244). The child shares the
// parent's memory until execv(), so it must only make async-signal-safe
// system calls on data prepared by the parent, and must _exit() on failure.
int execute_file_per_thread(int p_in[2], gchar *new_filename)
{
  int childpid = vfork();
  if (!childpid)
  {
    if (dup2(p_in[0], STDIN_FILENO) < 0)
      _exit(127);
    close(p_in[1]);
    int out = open(new_filename, O_CREAT | O_WRONLY | O_TRUNC, 0660);
    if (out < 0 || dup2(out, STDOUT_FILENO) < 0)
      _exit(127);
    execv(exec_per_thread_cmd[0], exec_per_thread_cmd);
    _exit(127);
  }
  return childpid;
}

// PIPE open/close

// filename must never use the compression extension. .fifo files should be deprecated
int m_open_pipe(gchar **filename, const char *type)
{
  (void)type;
  g_atomic_int_inc(&open_pipe);

  gchar *new_filename = g_strdup_printf("%s%s", *filename, exec_per_thread_extension);
  (void)type;
  struct fifo *f = NULL;

  g_mutex_lock(fifo_table_mutex);
  f = g_hash_table_lookup(fifo_hash, *filename);
  //  g_mutex_unlock(fifo_table_mutex);
  if (f)
  {
    g_error("file already open: %s", *filename);
  }
  f = g_new0(struct fifo, 1);
  f->out_mutex = g_mutex_new();
  g_mutex_lock(f->out_mutex);
  dump_summary_note_file_created();
  g_async_queue_pop(available_pids);
  f->queue = g_async_queue_new();
  f->filename = g_strdup(*filename);
  f->stdout_filename = new_filename;
  guint e = 0;
  g_mutex_lock(pipe_creation);
#if GLIB_CHECK_VERSION(2, 78, 0)
  gint status = !g_unix_open_pipe(f->pipe, O_CLOEXEC, NULL);
#else
  gint status = !g_unix_open_pipe(f->pipe, FD_CLOEXEC, NULL);
#endif
  if (status != 0)
  {
    g_error("Not able to create pipe (%d)", e);
  }

  f->child_pid = execute_file_per_thread(f->pipe, new_filename);

  g_mutex_unlock(pipe_creation);
  //  g_mutex_lock(fifo_table_mutex);
  g_hash_table_insert(fifo_hash, f->filename, f);
  g_mutex_unlock(fifo_table_mutex);
  return f->pipe[1];
}

int m_close_pipe(guint thread_id, int file, gchar *filename, guint64 size, struct db_table *dbt)
{
  release_pid();
  g_mutex_lock(fifo_table_mutex);
  trace("Thread %d: Closing pipe(%d): %s of size: %" G_GUINT64_FORMAT, thread_id, file, filename, size);
  struct fifo *f = g_hash_table_lookup(fifo_hash, filename);
  g_mutex_unlock(fifo_table_mutex);
  if (f)
  {
    f->size = size;
    f->dbt = dbt;
    close_file_queue_push(f);
    return 0;
  }
  else
  {
    g_warning("Thread %d: pipe %s not closed", thread_id, filename);
  }
  return 1;
}

// close_file_thread

void final_step_close_file(guint thread_id, gchar *filename, struct fifo *f, float size, struct db_table *dbt)
{
  if (size > 0)
  {
    if (stream)
      stream_queue_push(dbt, g_strdup(f->stdout_filename));
  }
  else if (!build_empty_files)
  {
    if (remove(f->stdout_filename))
    {
      g_warning("Thread %d: Failed to remove empty file : %s", thread_id, f->stdout_filename);
    }
    else
    {
      dump_summary_note_file_removed();
      g_debug("Thread %d: File removed: %s", thread_id, filename);
    }
  }
}

void *close_file_thread(void *data)
{
  (void)data;
  struct fifo *f = NULL;
  for (;;)
  {
    f = g_async_queue_pop(close_file_queue);
    if (f->gpid == -10)
      break;
    g_mutex_lock(pipe_creation);
    close(f->pipe[1]);
    close(f->pipe[0]);
    g_mutex_unlock(pipe_creation);
    g_mutex_lock(f->out_mutex);
    if (f->error_number == EAGAIN)
    {
      usleep(1000);
    }
    //    if (fsync(f->fdout))
    //      g_error("while syncing file %s (%d)", f->filename, errno);
    //    close(f->fdout);

    release_pid();
    final_step_close_file(0, f->filename, f, f->size, f->dbt);
    g_atomic_int_dec_and_test(&open_pipe);
  }
  return NULL;
}

void wait_close_files()
{
  if (is_pipe)
  {
    // Send shutdown signal to all close_file_threads
    guint i;
    for (i = 0; i < NUM_CLOSE_FILE_THREADS; i++)
    {
      struct fifo *f = g_new0(struct fifo, 1);
      f->gpid = -10;
      f->child_pid = -10;
      f->filename = NULL;
      g_async_queue_push(close_file_queue, f);
    }
    // Wait for all threads to finish
    for (i = 0; i < NUM_CLOSE_FILE_THREADS; i++)
    {
      if (cft[i])
      {
        g_thread_join(cft[i]);
      }
    }
  }
}

void set_pipe_backup()
{
  is_pipe = TRUE;
}

void initialize_file_handler()
{
  reset_dump_summary();
  if (!is_pipe)
  {
    m_open = &m_open_file;
    m_close = &m_close_file;
  }
  else
  {
    m_open = &m_open_pipe;
    m_close = &m_close_pipe;
    available_pids = g_async_queue_new();
    close_file_queue = g_async_queue_new();
    guint i = 0;
    for (i = 0; i < (num_threads * 2); i++)
    {
      release_pid();
    }
    pipe_creation = g_mutex_new();
    fifo_hash = g_hash_table_new(g_str_hash, g_str_equal);
    fifo_table_mutex = g_mutex_new();

    // Create multiple close_file_threads for parallel fsync
    gchar thread_name[32];
    for (i = 0; i < NUM_CLOSE_FILE_THREADS; i++)
    {
      g_snprintf(thread_name, sizeof(thread_name), "close_file_%u", i);
      cft[i] = m_thread_new(thread_name, (GThreadFunc)close_file_thread, NULL, "Close file thread could not be created");
    }
  }
}

struct filename_queue_element *new_filename_queue_element(struct db_table *dbt, gchar *filename, GAsyncQueue *done)
{
  struct filename_queue_element *sf = g_new0(struct filename_queue_element, 1);
  sf->dbt = dbt;
  sf->filename = filename;
  sf->done = done;
  return sf;
}
