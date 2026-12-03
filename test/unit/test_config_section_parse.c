/* Issue #2302: a failed config file section parse must not touch options set
 * by earlier parses.
 *
 * When g_option_context_parse() fails, GLib reverts every string option the
 * context has recorded, from every parse it has run on it, and frees the
 * strings it allocated for them. If config file sections were parsed on the
 * command line's context, a bad value in a section would free strings the
 * program may already have freed: a double free, seen only with some heap
 * layouts. Each section is now parsed on a new context, so a failure reverts
 * only what that section set.
 *
 * The test does not rely on catching the double free. The program "replaces"
 * an option set on the command line, then a config section with a bad value
 * fails to parse and exits. An atexit handler reports the option's value: a
 * revert of the command line parse would have reset it. */
#include <glib.h>
#include <glib/gstdio.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#include "common.h"
#include "common_options.h"

/* initialize_common_options() calls these; they live in files not linked
 * here. Neither is reached: the section parse fails first. */
void set_connection_defaults_file_and_group(gchar *cdf, const gchar *group)
{
  (void)cdf;
  (void)group;
}

static gchar *name = NULL;
static gint   threads = 0;

static GOptionEntry test_entries[] = {
    {"name", 0, 0, G_OPTION_ARG_STRING, &name, "A string option", NULL},
    {"threads", 0, 0, G_OPTION_ARG_INT, &threads, "An integer option", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static GOptionContext *new_test_context(void)
{
  GOptionContext *context = g_option_context_new(NULL);
  g_option_context_add_main_entries(context, test_entries, NULL);
  g_option_context_set_help_enabled(context, FALSE);
  return context;
}

static int report_fd = -1;

static void report_name(void)
{
  dprintf(report_fd, "%s", name ? name : "(null)");
}

static void run_child(const gchar *config_path)
{
  GOptionContext *context = new_test_context();
  gchar          *args[] = {(gchar *)"test", (gchar *)"--name=command-line", NULL};
  gchar         **argv = g_strdupv(args);
  gint            argc = 2;
  GError         *error = NULL;
  if (!g_option_context_parse(context, &argc, &argv, &error))
    _exit(10);
  if (g_strcmp0(name, "command-line"))
    _exit(11);

  /* What the program does with an option after parsing it, as
   * initialize_common_options() did with --defaults-file. The old string is
   * not freed, so a revert by GLib cannot double free it here. */
  name = (gchar *)"set-by-program";

  defaults_file = g_strdup(config_path);
  atexit(report_name);
  /* Parses section [test] of the config file: threads=abc fails to parse,
   * and m_critical() exits with EXIT_FAILURE. */
  initialize_common_options(new_test_context, "test");
  _exit(12);
}

int main(void)
{
  gchar  *dir = g_dir_make_tmp("test_config_section_XXXXXX", NULL);
  gchar  *config_path = g_build_filename(dir, "test.cnf", NULL);
  GError *error = NULL;
  g_assert_true(g_file_set_contents(config_path, "[test]\nthreads=abc\n", -1, &error));

  int pipe_fds[2];
  g_assert_cmpint(pipe(pipe_fds), ==, 0);
  pid_t pid = fork();
  g_assert_cmpint(pid, >=, 0);
  if (pid == 0)
  {
    close(pipe_fds[0]);
    report_fd = pipe_fds[1];
    run_child(config_path);
  }
  close(pipe_fds[1]);

  char    reported[64] = {0};
  ssize_t total = 0, n;
  while ((n = read(pipe_fds[0], reported + total, sizeof(reported) - 1 - total)) > 0)
    total += n;
  close(pipe_fds[0]);

  int status = 0;
  g_assert_cmpint(waitpid(pid, &status, 0), ==, pid);

  g_unlink(config_path);
  g_rmdir(dir);

  if (!WIFEXITED(status))
  {
    fprintf(stderr, "FAIL: the child died with signal %d\n", WTERMSIG(status));
    return 1;
  }
  if (WEXITSTATUS(status) != EXIT_FAILURE)
  {
    fprintf(stderr, "FAIL: the child exited with %d, expected %d (option parsing failed)\n",
        WEXITSTATUS(status), EXIT_FAILURE);
    return 1;
  }
  if (strcmp(reported, "set-by-program") != 0)
  {
    fprintf(stderr, "FAIL: the failed config section parse changed --name to '%s'\n", reported);
    return 1;
  }
  printf("config section parse regression passed\n");
  return 0;
}
