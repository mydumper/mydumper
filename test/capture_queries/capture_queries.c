/*
 * capture_queries: an LD_PRELOAD library that appends every statement that
 * mydumper or myloader sends with mysql_query() to the file named in
 * $CAPTURE_QUERIES_FILE, one per line, so a test can check which SET
 * statements were sent without reading the logs of the server (issue #2479).
 * It is not linked to the client library: it uses the one the program loads.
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
