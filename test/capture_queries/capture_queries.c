/*
 * capture_queries: an LD_PRELOAD library that appends every statement that
 * mydumper or myloader sends with mysql_query() to the file named in
 * $CAPTURE_QUERIES_FILE, one per line, so a test can check which SET
 * statements were sent without reading the logs of the server (issue #2479).
 * It is not linked to the client library: it uses the one the program loads.
 *
 * With $CAPTURE_REAL_QUERIES_FILE, the statements sent with mysql_real_query()
 * (the CREATE TABLE, ALTER TABLE and INSERT statements of myloader) are
 * appended to that file, one per line, their newlines and backslashes written
 * as \n and \\, so a test can check them and their order (issue #2469).
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct st_mysql MYSQL;

static pthread_mutex_t capture_mutex = PTHREAD_MUTEX_INITIALIZER;

static void capture(const char *query)
{
  const char *file = getenv("CAPTURE_QUERIES_FILE");
  if (file == NULL || query == NULL)
    return;
  pthread_mutex_lock(&capture_mutex);
  FILE *out = fopen(file, "a");
  if (out != NULL)
  {
    fprintf(out, "%s\n", query);
    fclose(out);
  }
  pthread_mutex_unlock(&capture_mutex);
}

int mysql_query(MYSQL *mysql, const char *query)
{
  static int (*real_mysql_query)(MYSQL *, const char *) = NULL;
  if (real_mysql_query == NULL)
    real_mysql_query = (int (*)(MYSQL *, const char *))dlsym(RTLD_NEXT, "mysql_query");
  capture(query);
  return real_mysql_query(mysql, query);
}

static void capture_real(const char *query, unsigned long length)
{
  const char *file = getenv("CAPTURE_REAL_QUERIES_FILE");
  if (file == NULL || query == NULL)
    return;
  pthread_mutex_lock(&capture_mutex);
  FILE *out = fopen(file, "a");
  if (out != NULL)
  {
    for (unsigned long i = 0; i < length; i++)
    {
      if (query[i] == '\n')
        fputs("\\n", out);
      else if (query[i] == '\\')
        fputs("\\\\", out);
      else
        fputc(query[i], out);
    }
    fputc('\n', out);
    fclose(out);
  }
  pthread_mutex_unlock(&capture_mutex);
}

int mysql_real_query(MYSQL *mysql, const char *query, unsigned long length)
{
  static int (*real_mysql_real_query)(MYSQL *, const char *, unsigned long) = NULL;
  if (real_mysql_real_query == NULL)
    real_mysql_real_query = (int (*)(MYSQL *, const char *, unsigned long))dlsym(RTLD_NEXT, "mysql_real_query");
  capture_real(query, length);
  return real_mysql_real_query(mysql, query, length);
}
