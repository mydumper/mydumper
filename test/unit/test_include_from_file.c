// --include-from-file reads one database.table per line. Like
// --omit-from-file, the trailing whitespace of a line is not part of the name,
// so a file with CRLF line endings works, and blank lines are skipped. A file
// that cannot be read is an error, instead of including no table.
#include <glib.h>
#include <glib/gstdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#include "common.h"

#include "tables_includelist.h"

extern gchar *tables_list;
extern gchar *tables_includelist_file;
extern char **tables;

// Loads -T t_option and an --include-from-file with contents into tables
static void load(const gchar *t_option, const gchar *contents)
{
  gchar  *path = NULL;
  GError *error = NULL;
  gint    fd = g_file_open_tmp("include_from_file_XXXXXX", &path, &error);
  g_assert_no_error(error);
  close(fd);
  g_assert_true(g_file_set_contents(path, contents, -1, &error));
  g_assert_no_error(error);

  g_strfreev(tables);
  tables = NULL;
  tables_list = (gchar *)t_option;
  tables_includelist_file = path;
  load_include_tables();
  g_assert_nonnull(tables);

  g_unlink(path);
  g_free(path);
}

static void check(const gchar *t_option, const gchar *contents, const gchar *const *expected)
{
  load(t_option, contents);
  g_assert_cmpuint(g_strv_length(tables), ==, g_strv_length((gchar **)expected));
  for (guint i = 0; expected[i] != NULL; i++)
    g_assert_cmpstr(tables[i], ==, expected[i]);
}

int main(void)
{
  const gchar *t1_t2[] = {"db.t1", "db.t2", NULL};
  const gchar *t1[] = {"db.t1", NULL};
  const gchar *none[] = {NULL};

  // LF line endings, with and without a newline at the end
  check(NULL, "db.t1\ndb.t2\n", t1_t2);
  check(NULL, "db.t1\ndb.t2", t1_t2);
  check(NULL, "db.t1\n", t1);

  // CRLF line endings
  check(NULL, "db.t1\r\ndb.t2\r\n", t1_t2);
  check(NULL, "db.t1\r\ndb.t2", t1_t2);

  // Trailing spaces and tabs
  check(NULL, "db.t1  \ndb.t2\t\n", t1_t2);

  // Blank lines, also at the end of a CRLF file
  check(NULL, "db.t1\n\ndb.t2\n", t1_t2);
  check(NULL, "\ndb.t1\n  \n\ndb.t2\n\n", t1_t2);
  check(NULL, "db.t1\r\n\r\ndb.t2\r\n\r\n", t1_t2);

  // Spaces inside a name are kept
  const gchar *inner[] = {"db.my table", "my db.t_1", NULL};
  check(NULL, "db.my table\r\nmy db.t_1 \r\n", inner);

  // An empty file, or one with only blank lines, includes nothing
  check(NULL, "", none);
  check(NULL, "\r\n\n \n", none);

  // -T entries come first
  const gchar *t0_t1_t2[] = {"db.t0", "db.t1", "db.t2", NULL};
  check("db.t0", "db.t1\r\ndb.t2\r\n", t0_t1_t2);

  // The entries of a CRLF file match the tables they name
  gchar db[] = "db", t1_name[] = "t1", t_2_name[] = "t_2", t3_name[] = "t3";
  load(NULL, "db.t1\r\ndb.t_2\r\n");
  g_assert_true(is_table_in_list(db, t1_name, tables));
  g_assert_true(is_table_in_list(db, t_2_name, tables));
  g_assert_false(is_table_in_list(db, t3_name, tables));

  // A file that cannot be read stops the program
  g_strfreev(tables);
  tables = NULL;
  tables_list = NULL;
  tables_includelist_file = (gchar *)"/nonexistent/include_from_file.txt";
  pid_t pid = fork();
  g_assert_cmpint(pid, >=, 0);
  if (pid == 0)
  {
    load_include_tables();
    _exit(0);
  }
  int status = 0;
  g_assert_cmpint(waitpid(pid, &status, 0), ==, pid);
  g_assert_true(WIFEXITED(status));
  g_assert_cmpint(WEXITSTATUS(status), ==, EXIT_FAILURE);

  return 0;
}
