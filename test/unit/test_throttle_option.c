/* --throttle: the sleep between chunks (mydumper) and INSERT statements
 * (myloader) doubles while the variable is above its value, up to the limit
 * given in microseconds before the ':' (60 seconds by default), and halves
 * while it is below.
 *
 * Each case parses an argument list with the real common_entries and then
 * runs next_throttle_time() as monitor_throttling_thread() does every two
 * seconds. */
#include <glib.h>
#include <stdio.h>
#include <stdlib.h>

#include "common.h"

#include "common_options.h"

/* Referenced by common_options.c, never reached here. */
void set_connection_defaults_file_and_group(gchar *cdf, const gchar *group)
{
  (void)cdf;
  (void)group;
}

static int failures = 0;

static void parse(const gchar *const *args)
{
  g_free(throttle_variable);
  throttle_variable = NULL;
  throttle_value = 0;
  throttle_max_usleep_limit = 60000000;

  GOptionContext *context = g_option_context_new(NULL);
  g_option_context_add_main_entries(context, common_entries, NULL);
  g_option_context_set_help_enabled(context, FALSE);
  gchar  **argv = g_strdupv((gchar **)args);
  gint     argc = (gint)g_strv_length(argv);
  GError  *error = NULL;
  gboolean ok = g_option_context_parse(context, &argc, &argv, &error);
  if (!ok)
  {
    printf("FAIL %s: %s\n", args[1], error ? error->message : "parse failed");
    failures++;
  }
  if (error)
    g_error_free(error);
  g_strfreev(argv);
  g_option_context_free(context);
}

/* Two minutes with the variable above its value: the sleep never goes down,
 * never passes the limit and ends at it. */
static void expect_limit(const gchar *option, guint limit)
{
  parse((const gchar *const[]){"test", option, NULL});
  guint time = 0, previous = 0;
  for (guint check = 1; check <= 60; check++)
  {
    time = next_throttle_time(time, throttle_value + 1, throttle_value, throttle_max_usleep_limit);
    if (time < previous || time > limit)
    {
      printf("FAIL %s: check %u, sleep %u us after %u us, limit %u us\n", option, check, time, previous, limit);
      failures++;
      return;
    }
    previous = time;
  }
  if (time != limit)
  {
    printf("FAIL %s: sleep %u us, expected the limit %u us\n", option, time, limit);
    failures++;
    return;
  }
  printf("ok   %s: up to %u us\n", option, limit);
}

static void expect_time(const gchar *name, guint got, guint expected)
{
  if (got != expected)
  {
    printf("FAIL %s: %u, expected %u\n", name, got, expected);
    failures++;
  }
  else
    printf("ok   %s: %u\n", name, got);
}

int main(void)
{
  expect_limit("--throttle", 60000000);
  expect_limit("--throttle=Threads_running=10", 60000000);
  expect_limit("--throttle=2000000:Threads_running=10", 2000000);
  expect_limit("--throttle=5000:Threads_running=10", 5000);

  parse((const gchar *const[]){"test", "--throttle=Threads_running=10", NULL});
  expect_time("first sleep", next_throttle_time(0, 11, throttle_value, throttle_max_usleep_limit), 10000);
  expect_time("doubled", next_throttle_time(10000, 11, throttle_value, throttle_max_usleep_limit), 20000);
  expect_time("halved below the value", next_throttle_time(20000, 9, throttle_value, throttle_max_usleep_limit), 10000);
  expect_time("kept at the value", next_throttle_time(20000, 10, throttle_value, throttle_max_usleep_limit), 20000);
  expect_time("no sleep below the value", next_throttle_time(0, 9, throttle_value, throttle_max_usleep_limit), 0);
  expect_time("no wrap past G_MAXUINT", next_throttle_time(3000000000U, 11, throttle_value, G_MAXUINT), G_MAXUINT);

  return failures ? EXIT_FAILURE : EXIT_SUCCESS;
}
