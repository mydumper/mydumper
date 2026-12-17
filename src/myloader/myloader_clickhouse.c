/* Restore into ClickHouse through its MySQL protocol port (issue #886).
 *
 * ClickHouse can not run the CREATE TABLE statements of a MySQL dump: they
 * are translated into a MergeTree table with the same columns, ordered by the
 * primary key. The translation reads the CREATE TABLE as SHOW CREATE TABLE
 * writes it, one column or index per line. */
#include <string.h>

#include "myloader_clickhouse.h"

/* The ClickHouse type that stores the values that mydumper dumps for a MySQL
 * type, given in lower case with its arguments, as "decimal(10,2)". Any type
 * that is not a number nor a date is a String: ClickHouse strings are bytes,
 * so text, binary, ENUM, SET, JSON, BIT, TIME and spatial values are kept as
 * mydumper writes them. */
gchar *clickhouse_column_type(const gchar *mysql_type, gboolean is_unsigned)
{
  const gchar *args = strchr(mysql_type, '(');
  gchar       *base = args ? g_strndup(mysql_type, args - mysql_type) : g_strdup(mysql_type);
  gchar       *result = NULL;
  static const struct
  {
    const gchar *mysql, *clickhouse;
  } integers[] = {
      {"tinyint", "Int8"},
      {"smallint", "Int16"},
      {"mediumint", "Int32"},
      {"int", "Int32"},
      {"integer", "Int32"},
      {"bigint", "Int64"},
  };
  for (guint i = 0; i < G_N_ELEMENTS(integers) && !result; i++)
    if (!g_ascii_strcasecmp(base, integers[i].mysql))
      result = g_strconcat(is_unsigned ? "U" : "", integers[i].clickhouse, NULL);
  if (result)
    ;
  else if (!g_ascii_strcasecmp(base, "float"))
    result = g_strdup("Float32");
  else if (!g_ascii_strcasecmp(base, "double") || !g_ascii_strcasecmp(base, "real"))
    result = g_strdup("Float64");
  else if (!g_ascii_strcasecmp(base, "decimal") || !g_ascii_strcasecmp(base, "numeric"))
    // DECIMAL alone is DECIMAL(10,0) in MySQL, Decimal(10,0) in ClickHouse
    result = g_strconcat("Decimal", args ? args : "(10,0)", NULL);
  else if (!g_ascii_strcasecmp(base, "year"))
    result = g_strdup("UInt16");
  else if (!g_ascii_strcasecmp(base, "date"))
    // Date only goes from 1970: Date32 from 1900
    result = g_strdup("Date32");
  else if (!g_ascii_strcasecmp(base, "datetime") || !g_ascii_strcasecmp(base, "timestamp"))
    // DateTime only goes from 1970 and has no fraction of second: DateTime64
    // from 1900, with the fractional digits of the column
    result = g_strconcat("DateTime64", args ? args : "(0)", NULL);
  else
    result = g_strdup("String");
  g_free(base);
  return result;
}

/* Index of the character after the identifier quoted with quote at s, which
 * may hold doubled quotes, or 0 if it is not closed */
static gsize skip_identifier(const gchar *s, gchar quote)
{
  gsize i = 1;
  while (s[i])
  {
    if (s[i] == quote)
    {
      if (s[i + 1] != quote)
        return i + 1;
      i++;
    }
    i++;
  }
  return 0;
}

/* Index of the character after the string literal at s, quoted with ' or " */
static gsize skip_string(const gchar *s)
{
  gchar q = s[0];
  gsize i = 1;
  while (s[i])
  {
    if (s[i] == '\\' && s[i + 1])
      i++;
    else if (s[i] == q)
    {
      if (s[i + 1] != q)
        return i + 1;
      i++;
    }
    i++;
  }
  return i;
}

/* The words of a column definition after its type, in upper case, without
 * string literals and parenthesized expressions, which may hold any word: the
 * DEFAULT value, the COMMENT or the expression of a generated column. */
static gchar **attribute_words(const gchar *s)
{
  GString *words = g_string_new(NULL);
  guint    depth = 0;
  for (gsize i = 0; s[i];)
  {
    if (s[i] == '\'' || s[i] == '"')
      i += skip_string(&s[i]);
    else if (s[i] == '(')
    {
      depth++;
      i++;
    }
    else if (s[i] == ')')
    {
      if (depth > 0)
        depth--;
      i++;
    }
    else
    {
      if (depth == 0)
        g_string_append_c(words, g_ascii_isalnum(s[i]) || s[i] == '_' ? g_ascii_toupper(s[i]) : ' ');
      i++;
    }
  }
  gchar **split = g_strsplit_set(words->str, " ", -1);
  g_string_free(words, TRUE);
  return split;
}

static gboolean has_words(gchar **words, const gchar *first, const gchar *second)
{
  for (guint i = 0; words[i]; i++)
    if (!g_strcmp0(words[i], first))
    {
      if (second == NULL)
        return TRUE;
      guint j = i + 1;
      while (words[j] && !*words[j])
        j++;
      if (!g_strcmp0(words[j], second))
        return TRUE;
    }
  return FALSE;
}

/* The ClickHouse column of a MySQL column definition, as "`a` Nullable(Int32)",
 * or NULL when the column is generated: mydumper does not dump its values */
static gchar *clickhouse_column(const gchar *line, gchar quote)
{
  gsize end = skip_identifier(line, quote);
  if (end == 0)
    return NULL;
  gchar       *name = g_strndup(line, end);
  const gchar *p = line + end;
  while (*p == ' ')
    p++;
  const gchar *type_start = p;
  while (*p && *p != ' ' && *p != '(' && *p != ',')
    p++;
  if (*p == '(')
  {
    guint depth = 0;
    while (*p)
    {
      if (*p == '\'' || *p == '"')
      {
        p += skip_string(p);
        continue;
      }
      if (*p == '(')
        depth++;
      else if (*p == ')' && --depth == 0)
      {
        p++;
        break;
      }
      p++;
    }
  }
  gchar   *mysql_type = g_strndup(type_start, p - type_start);
  gchar  **words = attribute_words(p);
  gchar   *column = NULL;
  gboolean generated = has_words(words, "GENERATED", NULL) || has_words(words, "VIRTUAL", NULL) || has_words(words, "STORED", NULL) ||
                       has_words(words, "PERSISTENT", NULL);
  if (!generated)
  {
    gchar *type = clickhouse_column_type(mysql_type, has_words(words, "UNSIGNED", NULL));
    if (has_words(words, "NOT", "NULL"))
      column = g_strdup_printf("%s %s", name, type);
    else
      column = g_strdup_printf("%s Nullable(%s)", name, type);
    g_free(type);
  }
  g_strfreev(words);
  g_free(mysql_type);
  g_free(name);
  return column;
}

/* The columns of "PRIMARY KEY (`a`,`b`(10))", without the prefix lengths */
static gchar *primary_key_columns(const gchar *line, gchar quote)
{
  const gchar *p = strchr(line, '(');
  if (p == NULL)
    return NULL;
  GString *columns = g_string_new(NULL);
  p++;
  while (*p && *p != ')')
  {
    if (*p == quote)
    {
      gsize end = skip_identifier(p, quote);
      if (end == 0)
        break;
      if (columns->len)
        g_string_append_c(columns, ',');
      g_string_append_len(columns, p, end);
      p += end;
    }
    else if (*p == '(')
    {
      // A prefix length, as `b`(10)
      while (*p && *p != ')')
        p++;
      if (*p)
        p++;
    }
    else
      p++;
  }
  return g_string_free(columns, columns->len == 0);
}

/* The MergeTree CREATE TABLE of a MySQL CREATE TABLE, ended with ";\n", or
 * NULL when it is not one. The columns get the types of
 * clickhouse_column_type(), Nullable unless they are NOT NULL, and the table
 * is ordered by the primary key, or by nothing without one. The indexes,
 * constraints, default values, comments and table options are left out: the
 * dump gives every value of every column. */
gchar *clickhouse_create_table(const gchar *create_table, gchar quote)
{
  const gchar *p = create_table;
  if (g_ascii_strncasecmp(p, "CREATE TABLE ", 13))
    return NULL;
  p += 13;
  if (!g_ascii_strncasecmp(p, "IF NOT EXISTS ", 14))
    p += 14;
  if (*p != quote)
    return NULL;
  gsize end = skip_identifier(p, quote);
  if (end == 0)
    return NULL;
  p += end;
  // A table name qualified with its database
  if (*p == '.' && p[1] == quote)
  {
    end = skip_identifier(p + 1, quote);
    if (end == 0)
      return NULL;
    p += end + 1;
  }
  while (*p == ' ')
    p++;
  if (*p != '(')
    return NULL;
  GString *result = g_string_new_len(create_table, p - create_table);
  g_string_append(result, "(\n");
  gchar  **lines = g_strsplit(p + 1, "\n", -1);
  gchar   *order_by = NULL;
  gboolean first = TRUE, closed = FALSE;
  for (guint i = 0; lines[i] && !closed; i++)
  {
    gchar *line = g_strstrip(lines[i]);
    gsize  len = strlen(line);
    if (len == 0)
      continue;
    if (line[0] == ')')
    {
      closed = TRUE;
      break;
    }
    if (line[len - 1] == ',')
      line[len - 1] = '\0';
    if (line[0] == quote)
    {
      gchar *column = clickhouse_column(line, quote);
      if (column)
      {
        g_string_append_printf(result, "%s  %s", first ? "" : ",\n", column);
        first = FALSE;
        g_free(column);
      }
    }
    else if (!g_ascii_strncasecmp(line, "PRIMARY KEY", 11))
    {
      g_free(order_by);
      order_by = primary_key_columns(line, quote);
    }
    // KEY, UNIQUE KEY, FULLTEXT, SPATIAL, CONSTRAINT and CHECK are left out
  }
  g_strfreev(lines);
  if (!closed || first)
  {
    g_free(order_by);
    g_string_free(result, TRUE);
    return NULL;
  }
  g_string_append_printf(result, "\n) ENGINE = MergeTree ORDER BY %s%s%s;\n", order_by ? "(" : "", order_by ? order_by : "tuple()", order_by ? ")" : "");
  g_free(order_by);
  return g_string_free(result, FALSE);
}
