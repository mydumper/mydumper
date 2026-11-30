/*
 * fake_num_flag: an LD_PRELOAD library that reproduces issue #2413.
 *
 * With some client libraries (MariaDB's mysqlclient-compat libmariadb.so.3),
 * mysql_fetch_fields() returns string columns with NUM_FLAG set. mydumper
 * writes every NUM_FLAG column without quotes, so VARCHAR values end up
 * unquoted in the INSERT statements and the dump still reports success.
 *
 * This library wraps mysql_fetch_fields() and sets NUM_FLAG on the string
 * columns of the tables listed in FAKE_NUM_FLAG_TABLES (a comma separated
 * list of table names, matched against MYSQL_FIELD.org_table), so the bug can
 * be reproduced with any client library. Nothing else changes: the type,
 * length, charset and the rest of the flags are what the server sent.
 *
 * With FAKE_NUM_FLAG_MODE=type, the type of those columns is also changed to
 * MYSQL_TYPE_LONG, as a library that does not match the headers mydumper was
 * built with could report it. mydumper must then stop the dump.
 *
 * Every field it changes is reported on stderr, or in FAKE_NUM_FLAG_LOG, so
 * the test can check that the metadata was really altered.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <mysql.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef MYSQL_FIELD *(*fetch_fields_fn)(MYSQL_RES *);

static int table_selected(const char *table)
{
  const char *list = getenv("FAKE_NUM_FLAG_TABLES");
  if (!list || !table || !*table)
    return 0;
  size_t      len = strlen(table);
  const char *p = list;
  while (*p)
  {
    const char *end = strchr(p, ',');
    size_t      n = end ? (size_t)(end - p) : strlen(p);
    if (n == len && strncmp(p, table, n) == 0)
      return 1;
    if (!end)
      break;
    p = end + 1;
  }
  return 0;
}

static int is_string_type(enum enum_field_types type)
{
  switch (type)
  {
    case MYSQL_TYPE_VARCHAR:
    case MYSQL_TYPE_VAR_STRING:
    case MYSQL_TYPE_STRING:
    case MYSQL_TYPE_TINY_BLOB:
    case MYSQL_TYPE_MEDIUM_BLOB:
    case MYSQL_TYPE_LONG_BLOB:
    case MYSQL_TYPE_BLOB:
      return 1;
    default:
      return 0;
  }
}

static void report(const MYSQL_FIELD *f)
{
  const char *path = getenv("FAKE_NUM_FLAG_LOG");
  FILE       *out = path ? fopen(path, "a") : stderr;
  if (!out)
    return;
  fprintf(out, "fake_num_flag: set NUM_FLAG on %s.%s type=%d flags=%u\n", f->org_table, f->org_name, (int)f->type, f->flags);
  if (out != stderr)
    fclose(out);
}

MYSQL_FIELD *mysql_fetch_fields(MYSQL_RES *res)
{
  static fetch_fields_fn real = NULL;
  if (!real)
  {
    real = (fetch_fields_fn)dlsym(RTLD_NEXT, "mysql_fetch_fields");
    if (!real)
    {
      fprintf(stderr, "fake_num_flag: cannot find mysql_fetch_fields: %s\n", dlerror());
      abort();
    }
  }
  MYSQL_FIELD *fields = real(res);
  if (!fields)
    return fields;
  unsigned int n = mysql_num_fields(res);
  for (unsigned int i = 0; i < n; i++)
  {
    MYSQL_FIELD *f = &fields[i];
    if (is_string_type(f->type) && !(f->flags & NUM_FLAG) && table_selected(f->org_table))
    {
      const char *mode = getenv("FAKE_NUM_FLAG_MODE");
      f->flags |= NUM_FLAG;
      if (mode && strcmp(mode, "type") == 0)
        f->type = MYSQL_TYPE_LONG;
      report(f);
    }
  }
  return fields;
}
