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

    Authors: David Ducos, Percona (david dot ducos at percona dot com)
*/

#include <glib/gstdio.h>
#include <unistd.h>

#include "common.h"

#include "pmm_thread.h"

gchar *pmm_resolution = NULL;
gchar *pmm_path = NULL;

static gboolean pmm = FALSE;
static gchar   *filename = NULL;
static GMutex  *pmm_mutex = NULL;
static GCond   *pmm_cond = NULL;
static gboolean kill_pmm = FALSE;
static gboolean pmm_announced = FALSE;
static GThread *pmm_thread = NULL;

static pmm_write_entries_func write_pmm_entries = NULL;

/* program names the metrics file, <pmm_path>/<program>.prom, so that mydumper
   and myloader running at the same time do not overwrite each other. */
void initialize_pmm(const gchar *program, pmm_write_entries_func _write_pmm_entries)
{
  write_pmm_entries = _write_pmm_entries;
  if (pmm_path)
  {
    pmm = TRUE;
    if (!pmm_resolution)
    {
      pmm_resolution = g_strdup("high");
    }
  }
  else if (pmm_resolution)
  {
    pmm = TRUE;
    pmm_path = g_strdup_printf("/usr/local/percona/pmm2/collectors/textfile-collector/%s-resolution", pmm_resolution);
  }
  if (pmm)
  {
    gchar *base = g_strdup_printf("%s.prom", program);
    filename = g_build_filename(pmm_path, base, NULL);
    g_free(base);
    pmm_mutex = g_mutex_new();
    pmm_cond = g_cond_new();
  }
}

/* Writes the metrics file every second until stop_pmm_thread(). */
static void *worker_pmm_thread(void *conf)
{
  GString *content = g_string_sized_new(200);
  g_mutex_lock(pmm_mutex);
  while (!kill_pmm)
  {
    g_mutex_unlock(pmm_mutex);
    write_pmm_entries(filename, content, conf);
    g_mutex_lock(pmm_mutex);
    gint64 end_time = g_get_monotonic_time() + G_TIME_SPAN_SECOND;
    while (!kill_pmm)
      if (!g_cond_wait_until(pmm_cond, pmm_mutex, end_time))
        break;
  }
  g_mutex_unlock(pmm_mutex);
  g_string_free(content, TRUE);
  return NULL;
}

/* conf must stay valid, and what write_pmm_entries reads from it allocated,
   until stop_pmm_thread(). */
void start_pmm_thread(void *conf)
{
  if (!pmm || pmm_thread != NULL)
    return;
  if (!pmm_announced)
  {
    g_message("Using PMM resolution %s at %s", pmm_resolution, pmm_path);
    pmm_announced = TRUE;
  }
  kill_pmm = FALSE;
  pmm_thread = m_thread_new("pmm", worker_pmm_thread, conf, "PMM thread could not be created");
  if (pmm_thread == NULL)
    m_critical("Could not create pmm thread");
}

/* Stops the thread and removes the metrics file: PMM must not go on reporting
   a process that is no longer working. */
void stop_pmm_thread()
{
  if (!pmm || pmm_thread == NULL)
    return;
  g_mutex_lock(pmm_mutex);
  kill_pmm = TRUE;
  g_cond_signal(pmm_cond);
  g_mutex_unlock(pmm_mutex);
  g_thread_join(pmm_thread);
  pmm_thread = NULL;
  g_remove(filename);
}

void print_pmm_help()
{
  print_string("pmm-path", pmm_path);
  print_string("pmm-resolution", pmm_resolution);
}
