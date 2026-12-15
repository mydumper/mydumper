/* Issue #2229: --threads (-t) defaults and the value-less form.
 *
 * - Without --threads: AUTO_THREADS_PERCENT (80%) of the CPUs, minimum 2.
 * - --threads without value, or --threads 0: all the CPUs.
 * - --threads N and mydumper's --threads A:B work as before.
 * - The CPUs are those allowed by the cgroup CPU limit, if lower: in a
 *   container g_get_num_processors() returns the CPUs of the host.
 *
 * Each case parses an argument list with the real common_entries and then
 * runs check_num_threads(). */
#include <glib.h>
#include <stdio.h>
#include <stdlib.h>

#include "common.h"
#include "common_options.h"

extern guint verbose;

/* Referenced by common_options.c, never reached here. */
void set_connection_defaults_file_and_group(gchar *cdf, const gchar *group)
{
  (void)cdf;
  (void)group;
}

static int failures = 0;

/* Parses args, returns FALSE if GLib rejects them. */
static gboolean parse(const gchar *const *args)
{
  num_threads = 0;
  num_threads_set = FALSE;
  num_non_transactional_threads = 0;
  num_non_transactional_threads_set = FALSE;
  max_threads_per_table = 0;
  verbose = 2;

  GOptionContext *context = g_option_context_new(NULL);
  g_option_context_add_main_entries(context, common_entries, NULL);
  g_option_context_set_help_enabled(context, FALSE);
  gchar **argv = g_strdupv((gchar **)args);
  gint    argc = (gint)g_strv_length(argv);
  GError *error = NULL;
  gboolean ok = g_option_context_parse(context, &argc, &argv, &error);
  if (error)
    g_error_free(error);
  g_strfreev(argv);
  g_option_context_free(context);
  if (ok)
    check_num_threads();
  return ok;
}

static void expect(const gchar *name, const gchar *const *args, guint threads, guint non_transactional)
{
  if (!parse(args))
  {
    printf("FAIL %s: parse failed\n", name);
    failures++;
    return;
  }
  if (num_threads != threads || num_non_transactional_threads != non_transactional || max_threads_per_table != threads)
  {
    printf("FAIL %s: threads=%u non-transactional=%u per-table=%u, expected %u/%u/%u\n", name, num_threads,
        num_non_transactional_threads, max_threads_per_table, threads, non_transactional, threads);
    failures++;
    return;
  }
  printf("ok   %s: %u threads\n", name, num_threads);
}

int main(void)
{
  struct
  {
    const gchar *cpu_max, *quota, *period;
    guint        expected;
  } limits[] = {
      {"max 100000\n", NULL, NULL, 0},
      {"400000 100000\n", NULL, NULL, 4},
      {"150000 100000\n", NULL, NULL, 2},
      {"50000 100000", NULL, NULL, 1},
      {NULL, "-1\n", "100000\n", 0},
      {NULL, "200000\n", "100000\n", 2},
      {NULL, NULL, NULL, 0},
      {"garbage", NULL, NULL, 0},
  };
  for (guint i = 0; i < G_N_ELEMENTS(limits); i++)
  {
    guint got = cgroup_cpu_limit(limits[i].cpu_max, limits[i].quota, limits[i].period);
    if (got != limits[i].expected)
    {
      printf("FAIL cgroup_cpu_limit(%s, %s, %s) = %u, expected %u\n", limits[i].cpu_max, limits[i].quota,
          limits[i].period, got, limits[i].expected);
      failures++;
    }
  }
  printf("ok   cgroup_cpu_limit\n");

  guint cpus = get_available_cpus();
  if (cpus < 1 || cpus > g_get_num_processors())
  {
    printf("FAIL get_available_cpus() = %u, g_get_num_processors() = %u\n", cpus, g_get_num_processors());
    failures++;
  }
  guint all = MAX(cpus, MIN_THREAD_COUNT);
  guint auto_threads = MAX(cpus * AUTO_THREADS_PERCENT / 100, MIN_THREAD_COUNT);

  expect("no --threads", (const gchar *const[]){"test", NULL}, auto_threads, auto_threads);
  if (num_threads_set)
  {
    printf("FAIL no --threads: num_threads_set is TRUE\n");
    failures++;
  }
  expect("-t", (const gchar *const[]){"test", "-t", NULL}, all, all);
  expect("--threads", (const gchar *const[]){"test", "--threads", NULL}, all, all);
  expect("-t 0", (const gchar *const[]){"test", "-t", "0", NULL}, all, all);
  expect("--threads=0", (const gchar *const[]){"test", "--threads=0", NULL}, all, all);
  expect("--threads '' (empty config value)", (const gchar *const[]){"test", "--threads", "", NULL}, all, all);
  expect("-t 6", (const gchar *const[]){"test", "-t", "6", NULL}, 6, 6);
  expect("--threads=5", (const gchar *const[]){"test", "--threads=5", NULL}, 5, 5);
  expect("-t 1 (raised to the minimum)", (const gchar *const[]){"test", "-t", "1", NULL}, MIN_THREAD_COUNT,
      MIN_THREAD_COUNT);
  expect("-t 2:6", (const gchar *const[]){"test", "-t", "2:6", NULL}, 6, 2);

  expect("-t -v 3", (const gchar *const[]){"test", "-t", "-v", "3", NULL}, all, all);
  if (verbose != 3)
  {
    printf("FAIL -t -v 3: verbose=%u, expected 3\n", verbose);
    failures++;
  }

  if (parse((const gchar *const[]){"test", "-t", "foo", NULL}))
  {
    printf("FAIL -t foo: accepted\n");
    failures++;
  }
  else
    printf("ok   -t foo: rejected\n");

  return failures ? EXIT_FAILURE : EXIT_SUCCESS;
}
