/*
 * test_stream_carryover.c
 *
 * Drives the REAL process_stream() from src/myloader/myloader_stream.c over a
 * hand-built stream and asserts that every byte that went in comes back out.
 *
 * Issue #1687: when a buffer boundary falls inside what could be a file
 * header, process_stream() moves the tail of the buffer to the front and reads
 * the rest on the next fread(). That move used to be g_strlcpy(), a string
 * function that stops at the first NUL. The carry-over length is computed
 * arithmetically (`diff`) while g_strlcpy()'s copy length depends on the data,
 * so on any byte range containing a NUL the two silently disagree: the bytes
 * after the NUL are left as whatever the previous buffer had there, and the
 * next read still starts at `diff`. The byte count is preserved, so total_size
 * never drifts and nothing is logged -- the file lands with the right size and
 * the wrong content.
 *
 * There are two carry-over sites, on the mydumper-stream path, also covered
 * end-to-end by test/specific_41. The mysqldump path (myloader --mysqldump)
 * reads the stream by lines with getline() and has none: it is tested by
 * test_mysqldump_stream.
 *
 * No database and no server: process_stream() only needs stdin, a directory to
 * write into, and the handful of symbols stubbed below.
 *
 * Build/run:  ctest -R stream_carryover --output-on-failure
 *
 * REQUIRES: glib-2.0 and the MySQL/MariaDB client headers (common.h
 * includes <mysql.h>); no client library and no server.
 */

#include <glib.h>
#include <glib/gstdio.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* STREAM_BUFFER_SIZE, plus the prototypes of everything stubbed below -- taken
 * from the header rather than copied, so the cases follow the constant if it is
 * ever changed. */
#include "common.h"

/* The first fread() runs with diff == 0 and asks for stream_buffer_size - 1
 * bytes, so the first buffer holds stream offsets [0, STREAM_BUFFER_SIZE - 2]
 * and the last byte of the buffer is never written by fread(). */
#define FIRST_BUFFER_LEN (STREAM_BUFFER_SIZE - 1)

/* ── the globals and helpers process_stream() links against ───────────────── */

gchar   *directory = NULL;
gchar   *target_db = NULL;
gboolean no_stream = FALSE;
gboolean mysqldump = FALSE;

void set_thread_name(const char *format, ...) { (void)format; }
void trace(const char *format, ...) { (void)format; }

void m_critical(const char *fmt, ...)
{
  va_list ap;
  va_start(ap, fmt);
  fprintf(stderr, "  m_critical: ");
  vfprintf(stderr, fmt, ap);
  fprintf(stderr, "\n");
  va_end(ap);
  exit(2);
}

GThread *m_thread_new(const gchar *title, GThreadFunc func, gpointer data, const gchar *error_text)
{
  (void)title;
  (void)func;
  (void)data;
  (void)error_text;
  return NULL;
}

gboolean m_filename_has_suffix(gchar const *str, gchar const *suffix)
{
  return g_str_has_suffix(str, suffix);
}

/* process_stream() hands finished filenames to the loader */
void process_filename_push(const gchar *filename) { (void)filename; }
void process_filename_queue_end() {}

/* mirrors src/common.c: write(2), not fwrite -- the length can be negative */
int write_file(FILE *file, char *buff, int len)
{
  return (int)write(fileno(file), buff, len);
}

/* declared here rather than pulling in myloader.h, which needs <mysql.h> */
void *process_stream(void *stream_conf);

/* ── harness ──────────────────────────────────────────────────────────────── */

static int failed = 0;

static GString *stream_header(const char *name, gsize size)
{
  GString *s = g_string_new("\n-- ");
  g_string_append(s, name);
  g_string_append_c(s, ' ');
  g_string_append_printf(s, "%" G_GSIZE_FORMAT, size);
  g_string_append_c(s, '\n');
  return s;
}

/*
 * Deterministic filler that never contains 0x00 or 0x0a, so the only NUL and
 * the only newline in a payload are the ones the test places on purpose.
 */
static GString *filler(gsize n, guint32 seed)
{
  GString *s = g_string_sized_new(n);
  guint32  x = seed;
  for (gsize i = 0; i < n; i++)
  {
    x = x * 1103515245u + 12345u;
    guchar b = (guchar)((x >> 16) & 0xff);
    if (b == 0x00 || b == 0x0a)
      b = 0x41;
    g_string_append_c(s, (gchar)b);
  }
  return s;
}

/* Runs process_stream() over `wire` and returns the bytes it wrote to `name`.
 * The buffer is not called `stream`: common_options.h has a global of that
 * name and the project builds with -Wshadow -Werror. */
static GString *run_stream(const char *label, GString *wire, const char *name)
{
  gchar *dir = g_dir_make_tmp("md1687_XXXXXX", NULL);
  g_assert_nonnull(dir);
  gchar *in = g_build_filename(dir, "stdin.bin", NULL);
  /* a stream without it is incomplete */
  g_string_append(wire, "\n-- metadata 0\n");
  g_assert_true(g_file_set_contents(in, wire->str, wire->len, NULL));

  directory = dir;
  g_assert_nonnull(freopen(in, "rb", stdin));
  process_stream(NULL);

  gchar   *out = g_build_filename(dir, name, NULL);
  gchar   *metadata = g_build_filename(dir, "metadata", NULL);
  gchar   *data = NULL;
  gsize    len = 0;
  GString *got = NULL;
  if (g_file_get_contents(out, &data, &len, NULL))
    got = g_string_new_len(data, len);
  else
    fprintf(stderr, "  [%s] %s was never written\n", label, name);

  g_free(data);
  g_unlink(out);
  g_unlink(in);
  g_unlink(metadata);
  g_rmdir(dir);
  g_free(out);
  g_free(in);
  g_free(metadata);
  g_free(dir);
  directory = NULL;
  return got;
}

static void expect_identical(const char *label, GString *sent, GString *got)
{
  if (got == NULL)
  {
    fprintf(stderr, "  FAIL [%s]: nothing received\n", label);
    failed++;
    return;
  }
  if (got->len != sent->len)
  {
    fprintf(stderr, "  FAIL [%s]: received %" G_GSIZE_FORMAT " bytes, sent %" G_GSIZE_FORMAT "\n",
        label, got->len, sent->len);
    failed++;
    return;
  }
  gsize bad = 0, first = 0;
  for (gsize i = 0; i < sent->len; i++)
    if (got->str[i] != sent->str[i])
    {
      if (!bad)
        first = i;
      bad++;
    }
  if (bad)
  {
    fprintf(stderr,
        "  FAIL [%s]: same size (%" G_GSIZE_FORMAT ") but %" G_GSIZE_FORMAT
        " byte(s) differ, first at offset %" G_GSIZE_FORMAT " (sent 0x%02x, got 0x%02x)\n",
        label, sent->len, bad, first,
        (guchar)sent->str[first], (guchar)got->str[first]);
    failed++;
  }
  else
  {
    fprintf(stdout, "  pass [%s]: %" G_GSIZE_FORMAT " bytes identical\n", label, sent->len);
  }
}

/*
 * Short-tail site: the last three bytes of the first buffer are LF, NUL, X.
 * g_strndup()/strlen() shrink the tail to "\n", which is a substring of
 * "\n-- ", so the carry-over fires; g_strlcpy() then moves 1 byte of the 3.
 */
static void test_mydumper_short_tail(void)
{
  const char *name = "md1687.probe.bin";
  const gsize size = STREAM_BUFFER_SIZE + 200000; /* spans the boundary */
  GString    *hdr = stream_header(name, size);
  GString    *body = filler(size, 1687);

  gsize i0 = FIRST_BUFFER_LEN - 3 - hdr->len; /* payload index of the LF */
  body->str[i0] = '\n';
  body->str[i0 + 1] = '\0';
  body->str[i0 + 2] = 'X';

  GString *wire = g_string_new_len(hdr->str, hdr->len);
  g_string_append_len(wire, body->str, body->len);
  g_assert_cmpint(memcmp(wire->str + FIRST_BUFFER_LEN - 3, "\n\0X", 3), ==, 0);

  expect_identical("mydumper: short tail across the buffer boundary",
      body, run_stream("short tail", wire, name));

  g_string_free(wire, TRUE);
  g_string_free(body, TRUE);
  g_string_free(hdr, TRUE);
}

/*
 * Long-tail site: a chance "\n-- " inside the payload lands near the end of
 * the buffer, so the whole tail from it is carried over. The tail is payload
 * bytes, and g_strlcpy() stops at the first NUL in it.
 */
static void test_mydumper_chance_header(void)
{
  const char *name = "md1687.probea.bin";
  const gsize size = STREAM_BUFFER_SIZE + 200000; /* spans the boundary */
  GString    *hdr = stream_header(name, size);
  GString    *body = filler(size, 16871);

  gsize tag = FIRST_BUFFER_LEN - 99 - hdr->len; /* payload index of "\n-- " */
  memcpy(body->str + tag, "\n-- ", 4);
  body->str[tag + 10] = '\0';                          /* first NUL inside the tail */
  body->str[FIRST_BUFFER_LEN + 101 - hdr->len] = '\n'; /* ends the false line */

  GString *wire = g_string_new_len(hdr->str, hdr->len);
  g_string_append_len(wire, body->str, body->len);

  expect_identical("mydumper: chance \"\\n-- \" near the buffer boundary",
      body, run_stream("chance header", wire, name));

  g_string_free(wire, TRUE);
  g_string_free(body, TRUE);
  g_string_free(hdr, TRUE);
}

int main(void)
{
  fprintf(stdout, "=== test_stream_carryover ===\n");
  test_mydumper_short_tail();
  test_mydumper_chance_header();

  fprintf(stdout, "\n");
  if (failed)
  {
    fprintf(stderr, "RESULT: %d test(s) FAILED\n", failed);
    return 1;
  }
  fprintf(stdout, "RESULT: ALL TESTS PASSED\n");
  return 0;
}
