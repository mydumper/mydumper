/* Issue #2282: a removed option must warn instead of failing.
 *
 * add_removed_option_entries() adds the options of a removed_option table to
 * a GOptionContext, hidden from --help. On the command line and in the
 * program's section of the config file each one is accepted: with apply it
 * keeps working through its replacement, without apply it is ignored, and a
 * removed option that takes a value consumes it. print_removed_option_warnings()
 * prints one warning per option, even when it is given more than once. */
#include <glib.h>
#include <glib/gstdio.h>
#include <stdio.h>
#include <string.h>

#include "common.h"
#include "common_options.h"

/* initialize_common_options() calls it; it lives in a file not linked here. */
void set_connection_defaults_file_and_group(gchar *cdf, const gchar *group)
{
  (void)cdf;
  (void)group;
}

static gboolean new_flag = FALSE;
static guint    old_flag_applied = 0;
static gchar   *old_applied_value = NULL;

static GOptionEntry test_entries[] = {
    {"new-flag", 0, 0, G_OPTION_ARG_NONE, &new_flag, "The replacement of --old-flag", NULL},
    {NULL, 0, 0, G_OPTION_ARG_NONE, NULL, NULL, NULL}};

static gboolean apply_old_flag(const gchar *value, GError **error)
{
  (void)value;
  (void)error;
  new_flag = TRUE;
  old_flag_applied++;
  return TRUE;
}

static gboolean apply_old_applied(const gchar *value, GError **error)
{
  (void)error;
  g_free(old_applied_value);
  old_applied_value = g_strdup(value);
  return TRUE;
}

static const struct removed_option test_removed_options[] = {
    {"old-flag", 0, FALSE, "v1.0.0", "--new-flag", &apply_old_flag},
    {"old-applied", 0, TRUE, "v1.0.0", "--new-value", &apply_old_applied},
    {"old-value", 0, TRUE, "v1.0.0", "use --new-value", NULL},
    {"old-short", 'z', FALSE, "v0.15.3", NULL, NULL},
    {"old-config-only", 0, TRUE, "v0.16.3", "use --new-flag", NULL},
    {NULL, 0, FALSE, NULL, NULL, NULL}};

static GOptionContext *new_test_context(void)
{
  GOptionContext *context = g_option_context_new(NULL);
  g_option_context_add_main_entries(context, test_entries, NULL);
  add_removed_option_entries(context, test_removed_options);
  g_option_context_set_help_enabled(context, FALSE);
  return context;
}

static GPtrArray *warnings = NULL;

static void capture_log(const gchar *log_domain, GLogLevelFlags log_level, const gchar *message, gpointer user_data)
{
  (void)log_domain;
  (void)user_data;
  if (log_level & G_LOG_LEVEL_WARNING)
    g_ptr_array_add(warnings, g_strdup(message));
}

static int failures = 0;

static void check(gboolean ok, const gchar *what)
{
  if (!ok)
  {
    fprintf(stderr, "FAIL: %s\n", what);
    failures++;
  }
}

static gboolean has_warning(const gchar *expected)
{
  for (guint i = 0; i < warnings->len; i++)
    if (!g_strcmp0(g_ptr_array_index(warnings, i), expected))
      return TRUE;
  return FALSE;
}

int main(void)
{
  warnings = g_ptr_array_new_with_free_func(g_free);
  g_log_set_default_handler(capture_log, NULL);

  /* The command line: each removed option is accepted, --old-flag twice,
   * --old-value consumes its value and the positional argument is kept. */
  GOptionContext *context = new_test_context();
  gchar          *args[] = {(gchar *)"test", (gchar *)"--old-flag", (gchar *)"--old-value", (gchar *)"5",
               (gchar *)"--old-applied=x", (gchar *)"-z", (gchar *)"--old-flag", (gchar *)"positional", NULL};
  gchar         **argv = g_strdupv(args);
  gint            argc = g_strv_length(argv);
  GError         *error = NULL;
  gboolean        parsed = g_option_context_parse(context, &argc, &argv, &error);
  check(parsed, "the command line with removed options does not parse");
  if (!parsed)
    fprintf(stderr, "  %s\n", error->message);
  check(argc == 2 && !g_strcmp0(argv[1], "positional"), "--old-value did not consume only its value");
  check(new_flag, "--old-flag was not applied as --new-flag");
  check(old_flag_applied == 2, "--old-flag was not applied each time it was given");
  check(!g_strcmp0(old_applied_value, "x"), "--old-applied did not receive its value");

  gchar *help = g_option_context_get_help(context, FALSE, NULL);
  check(strstr(help, "--old-value") == NULL && strstr(help, "-z") == NULL && strstr(help, "Removed") == NULL, "a removed option is shown in --help");
  check(strstr(help, "new-flag") != NULL, "--help does not show --new-flag");
  g_free(help);
  g_option_context_free(context);
  g_strfreev(argv);

  /* The config file section: removed options are accepted there too, and
   * --old-flag, already given on the command line, warns only once. */
  gchar *dir = g_dir_make_tmp("test_removed_options_XXXXXX", NULL);
  gchar *config_path = g_build_filename(dir, "test.cnf", NULL);
  check(g_file_set_contents(config_path,
            "[test]\nold-flag=\nold-config-only=3\nold-applied=y\n"
            "[other]\nold-value=1\n",
            -1, &error),
      "cannot write the config file");
  defaults_file = g_strdup(config_path);
  initialize_common_options(new_test_context, "test");
  check(old_flag_applied == 3, "old-flag in the config file was not applied");
  check(!g_strcmp0(old_applied_value, "y"), "old-applied in the config file did not receive its value");

  check(warnings->len == 0, "a warning was printed before print_removed_option_warnings()");
  print_removed_option_warnings();
  check(has_warning("--old-flag was removed in v1.0.0 and is deprecated: it is applied as --new-flag, use that instead"),
      "no warning for --old-flag");
  check(has_warning("--old-applied was removed in v1.0.0 and is deprecated: it is applied as --new-value, use that instead"),
      "no warning for --old-applied");
  check(has_warning("--old-value was removed in v1.0.0 and is ignored; use --new-value"), "no warning for --old-value");
  check(has_warning("--old-short was removed in v0.15.3 and is ignored"), "no warning for -z");
  check(has_warning("--old-config-only was removed in v0.16.3 and is ignored; use --new-flag"),
      "no warning for old-config-only in the config file");
  check(warnings->len == 5, "not one warning per removed option");

  guint printed = warnings->len;
  print_removed_option_warnings();
  check(warnings->len == printed, "the warnings were printed twice");

  for (guint i = 0; i < warnings->len; i++)
    printf("warning: %s\n", (gchar *)g_ptr_array_index(warnings, i));

  g_unlink(config_path);
  g_rmdir(dir);
  if (failures)
  {
    fprintf(stderr, "%d check(s) failed\n", failures);
    return 1;
  }
  printf("removed options test passed\n");
  return 0;
}
