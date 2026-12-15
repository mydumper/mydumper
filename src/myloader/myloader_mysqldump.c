/*
    This program is free software: you can redistribute it and/or modify
    it under the terms of the GNU General Public License as published by
    the Free Software Foundation, either version 3 of the License, or
    (at your option) any later version.

    This program is distributed in the hope that it will be useful,
    but WITHOUT ANY WARRANTY; without even the implied warranty of
    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
    GNU General Public License for more details.

    You should have received a copy of the GNU General Public License
    along with this program.  If not, see <http://www.gnu.org/licenses/>.

        Authors:    David Ducos, Percona (david dot ducos at percona dot com)
*/

/*
  myloader --mysqldump --stream: an SQL dump read from stdin is split into the
  files that mydumper writes, so that myloader restores it in parallel.

  The dump can come from mysqldump or mariadb-dump of any version, taken with
  any options (--compact, --skip-comments, --skip-opt, --skip-quote-names,
  --no-create-info, --insert-ignore, ...), or from mysqlpump. Comments are not
  needed: the stream is cut into statements (quotes, comments, executable
  comments (versioned ones included) and DELIMITER are followed), and every statement is
  sent to the file of its kind and of the object it names:

    CREATE DATABASE                    db-schema-create.sql
    CREATE TABLE                       db.t-schema.sql
    INSERT / REPLACE                   db.t.NNNNN.sql, a new part every 64 MiB
    CREATE TRIGGER ... ON t            db.t-schema-triggers.sql
    CREATE VIEW (the placeholder)      db.v-schema.sql, a MEMORY table with
                                       the columns of the view, as mydumper
    CREATE ALGORITHM=... VIEW          db.v-schema-view.sql
    CREATE PROCEDURE / FUNCTION        db-schema-routines.sql
    CREATE EVENT                       db-schema-events.sql
    CREATE SEQUENCE, SETVAL            db.s-schema-sequence.sql

  The database is the one of the last USE, or the one that qualifies the name
  (mysqlpump writes `db`.`t`), which is removed so that -B maps it.

  Headers: the session settings of the dump header (SET NAMES, TIME_ZONE,
  SQL_MODE, FOREIGN_KEY_CHECKS, ...) are written at the top of every file, as
  mydumper does, without the @OLD_ variables that save them. A dump without
  header (--compact) gets the settings it was taken with by default: SET NAMES
  utf8mb4 and TIME_ZONE='+00:00'.

  Context and footers: the statements that prepare an object (SET @saved_x =
  @@x, SET x = ..., ALTER DATABASE) go to the file of the next object, and the
  statements that restore them after it go to the end of that same file, so a
  connection is left as it was found. mydumper's DROP ... IF EXISTS is added
  before triggers, routines, events and views; DELIMITER is written where a
  statement needs it.

  Left out: what myloader decides by itself or what only makes sense for a
  single session: DROP TABLE / DATABASE (--drop-table), USE (-B), LOCK
  TABLES, DISABLE KEYS, autocommit and COMMIT, SQL_LOG_BIN (--enable-binlog),
  GTID_PURGED, CHANGE MASTER, FLUSH PRIVILEGES, users and grants.
*/

#include <errno.h>
#include <glib/gstdio.h>
#include <mysql.h>
#include <stdio.h>
#include <string.h>

#include "myloader/myloader_mysqldump.h"

#include "myloader/myloader.h"
#include "myloader/myloader_common.h"
#include "myloader/myloader_global.h"
#include "myloader/myloader_process_filename.h"

#define MYSQLDUMP_DATA_FILE_SIZE (64 * 1024 * 1024)
#define MYSQLDUMP_MAX_OPEN_DATA_FILES 16
// myloader finds the end of a statement in the last 5 bytes of a line
#define MYSQLDUMP_MAX_SEMICOLONS 4
#define MYSQLDUMP_MAX_WARNINGS 20

/* ── statements ──────────────────────────────────────────────────────────── */

// The executable comments /*!NNNNN and /*M!NNNNNN. Version 999999 is the
// MariaDB sandbox line, a comment for every server.
static gboolean md_executable_comment(const gchar *p, const gchar *end, gsize *marker_len, guint *version, gboolean *mariadb)
{
  const gchar *q = p + 2;
  *mariadb = q < end && *q == 'M';
  if (*mariadb)
    q++;
  if (q >= end || *q != '!')
    return FALSE;
  q++;
  guint v = 0;
  while (q < end && g_ascii_isdigit(*q))
  {
    v = v * 10 + (*q - '0');
    q++;
  }
  *marker_len = q - p;
  *version = v;
  return v != 999999;
}

static gboolean md_line_comment(const gchar *p, const gchar *end)
{
  return *p == '#' || (*p == '-' && p + 1 < end && p[1] == '-' && (p + 2 == end || g_ascii_isspace(p[2]) || g_ascii_iscntrl(p[2])));
}

// @return the byte after the quoted string or identifier that starts at p
static const gchar *md_skip_quoted(const gchar *p, const gchar *end)
{
  gchar q = *p++;
  while (p < end)
  {
    if (*p == '\\' && q != '`')
      p += 2;
    else if (*p == q)
    {
      if (p + 1 < end && p[1] == q)
        p += 2;
      else
        return p + 1;
    }
    else
      p++;
  }
  return end;
}

// Cuts the stream into statements, as the mysql client does
struct md_lexer
{
  GString *stmt;
  gchar   *delimiter;
  gsize    scanned;     // bytes of stmt already scanned
  gchar    quote;       // the quote of the string or identifier that is open
  gboolean in_comment;  // inside /* ... */
  guint    executable;  // depth of /*! ... */
  gboolean has_code;    // stmt has something else than blanks and comments
  gsize    body_end;    // where the delimiter of the complete statement starts
  gsize    stmt_end;    // where the complete statement ends
};

// Scans the bytes of stmt not scanned yet. @return TRUE when a statement is
// complete: stmt[0, body_end) is its body, and stmt[stmt_end...] is the start
// of the next one
static gboolean md_lexer_scan(struct md_lexer *l)
{
  const gchar *s = l->stmt->str, *end = s + l->stmt->len;
  const gchar *p = s + l->scanned;
  gsize        dlen = strlen(l->delimiter);
  while (p < end)
  {
    if (l->quote)
    {
      // a string can go on in the next line
      const gchar *q = p;
      while (q < end && *q != l->quote && !(*q == '\\' && l->quote != '`'))
        q++;
      if (q >= end)
      {
        p = end;
        break;
      }
      if (*q == '\\')
      {
        if (q + 1 >= end)
        {
          p = end;
          break;
        }
        p = q + 2;
        continue;
      }
      if (q + 1 < end && q[1] == l->quote)
      {
        p = q + 2;
        continue;
      }
      if (q + 1 >= end)
      {
        // the next line may start with the same quote: wait for it
        p = q;
        break;
      }
      l->quote = 0;
      p = q + 1;
      continue;
    }
    if (l->in_comment)
    {
      const gchar *e = g_strstr_len(p, end - p, "*/");
      if (!e)
      {
        p = end - 1 > p ? end - 1 : p;  // keep a * that may be followed by /
        if (end - p > 1 || *p != '*')
          p = end;
        break;
      }
      l->in_comment = FALSE;
      p = e + 2;
      continue;
    }
    guchar c = *p;
    if (c == '\'' || c == '"' || c == '`')
    {
      l->has_code = TRUE;
      l->quote = c;
      p++;
      continue;
    }
    if (c == '/' && p + 1 < end && p[1] == '*')
    {
      gsize    marker_len;
      guint    version;
      gboolean mariadb;
      if (md_executable_comment(p, end, &marker_len, &version, &mariadb))
      {
        l->has_code = TRUE;
        l->executable++;
        p += marker_len;
      }
      else
      {
        l->in_comment = TRUE;
        p += 2;
      }
      continue;
    }
    if (c == '*' && l->executable && p + 1 < end && p[1] == '/')
    {
      l->executable--;
      p += 2;
      continue;
    }
    if (md_line_comment(p, end))
    {
      const gchar *e = memchr(p, '\n', end - p);
      p = e ? e : end;
      continue;
    }
    if (!l->executable && (gsize)(end - p) >= dlen && !memcmp(p, l->delimiter, dlen))
    {
      l->body_end = p - s;
      l->stmt_end = p - s + dlen;
      return TRUE;
    }
    if (!g_ascii_isspace(c))
      l->has_code = TRUE;
    p++;
  }
  l->scanned = p - s;
  return FALSE;
}

static void md_lexer_reset(struct md_lexer *l, gsize from)
{
  g_string_erase(l->stmt, 0, from);
  l->scanned = 0;
  l->quote = 0;
  l->in_comment = FALSE;
  l->executable = 0;
  l->has_code = FALSE;
}

/* ── tokens ──────────────────────────────────────────────────────────────── */

enum md_token_type
{
  MD_WORD,
  MD_QUOTED,  // `identifier`
  MD_STRING,  // 'string' or "string"
  MD_PUNCT
};

struct md_token
{
  enum md_token_type type;
  gsize              start, end;
};

struct md_tokens
{
  const gchar *text;
  gsize        len;
  GArray      *tokens;
  guint        version;  // version of the executable comment around the first token, 0 if none
  gboolean     mariadb;  // the executable comment is /*M!
  gboolean     executable;
};

// Tokens of the statement, without comments nor the markers of the executable
// comments; at most max tokens, all if 0
static void md_tokenize(struct md_tokens *t, const gchar *text, gsize len, guint max)
{
  t->text = text;
  t->len = len;
  t->version = 0;
  t->mariadb = FALSE;
  t->executable = FALSE;
  g_array_set_size(t->tokens, 0);
  const gchar *p = text, *end = text + len;
  guint        depth = 0;
  while (p < end && (!max || t->tokens->len < max))
  {
    guchar c = *p;
    if (g_ascii_isspace(c))
    {
      p++;
      continue;
    }
    if (c == '/' && p + 1 < end && p[1] == '*')
    {
      gsize    marker_len;
      guint    version;
      gboolean mariadb;
      if (md_executable_comment(p, end, &marker_len, &version, &mariadb))
      {
        if (!t->tokens->len && !t->executable)
        {
          t->executable = TRUE;
          t->version = version;
          t->mariadb = mariadb;
        }
        depth++;
        p += marker_len;
        continue;
      }
      const gchar *e = g_strstr_len(p + 2, end - p - 2, "*/");
      p = e ? e + 2 : end;
      continue;
    }
    if (c == '*' && depth && p + 1 < end && p[1] == '/')
    {
      depth--;
      p += 2;
      continue;
    }
    if (md_line_comment(p, end))
    {
      const gchar *e = memchr(p, '\n', end - p);
      p = e ? e + 1 : end;
      continue;
    }
    struct md_token tok;
    tok.start = p - text;
    if (c == '`' || c == '\'' || c == '"')
    {
      p = md_skip_quoted(p, end);
      tok.type = c == '`' ? MD_QUOTED : MD_STRING;
    }
    else if (g_ascii_isalnum(c) || c == '_' || c == '$' || c >= 0x80)
    {
      while (p < end && (g_ascii_isalnum(*p) || *p == '_' || *p == '$' || (guchar)*p >= 0x80))
        p++;
      tok.type = MD_WORD;
    }
    else
    {
      p++;
      tok.type = MD_PUNCT;
    }
    tok.end = p - text;
    g_array_append_val(t->tokens, tok);
  }
}

static struct md_token *md_tok(struct md_tokens *t, guint i)
{
  return i < t->tokens->len ? &g_array_index(t->tokens, struct md_token, i) : NULL;
}

static gboolean md_is(struct md_tokens *t, guint i, const gchar *word)
{
  struct md_token *tok = md_tok(t, i);
  gsize            l = strlen(word);
  return tok && tok->type == MD_WORD && tok->end - tok->start == l && !g_ascii_strncasecmp(t->text + tok->start, word, l);
}

static gboolean md_punct(struct md_tokens *t, guint i, gchar c)
{
  struct md_token *tok = md_tok(t, i);
  return tok && tok->type == MD_PUNCT && t->text[tok->start] == c;
}

static gboolean md_is_name(struct md_tokens *t, guint i)
{
  struct md_token *tok = md_tok(t, i);
  return tok && (tok->type == MD_WORD || tok->type == MD_QUOTED);
}

// @return the identifier of token i, without quotes
static gchar *md_identifier(struct md_tokens *t, guint i)
{
  struct md_token *tok = md_tok(t, i);
  if (tok->type == MD_WORD)
    return g_strndup(t->text + tok->start, tok->end - tok->start);
  gchar  *inner = g_strndup(t->text + tok->start + 1, tok->end - tok->start - 2);
  gchar   q[3] = {t->text[tok->start], t->text[tok->start], 0};
  gchar **sp = g_strsplit(inner, q, -1);
  gchar  *r = g_strjoinv(q + 1, sp);
  g_strfreev(sp);
  g_free(inner);
  return r;
}

static gchar *md_quote(const gchar *name)
{
  gchar **sp = g_strsplit(name, "`", -1);
  gchar  *inner = g_strjoinv("``", sp);
  gchar  *r = g_strdup_printf("`%s`", inner);
  g_strfreev(sp);
  g_free(inner);
  return r;
}

// A name, maybe qualified by its database: `db`.`name`
struct md_name
{
  gchar   *db;
  gchar   *name;
  gsize    start, end;  // where it is written in the statement
  gboolean rewrite;     // it is qualified or not quoted
};

static void md_name_clear(struct md_name *n)
{
  g_free(n->db);
  g_free(n->name);
  memset(n, 0, sizeof(*n));
}

// @return the index of the token after the name that starts at i, 0 if there is no name
static guint md_parse_name(struct md_tokens *t, guint i, struct md_name *n)
{
  memset(n, 0, sizeof(*n));
  if (!md_is_name(t, i))
    return 0;
  n->start = md_tok(t, i)->start;
  if (md_punct(t, i + 1, '.') && md_is_name(t, i + 2))
  {
    n->db = md_identifier(t, i);
    n->name = md_identifier(t, i + 2);
    n->end = md_tok(t, i + 2)->end;
    n->rewrite = TRUE;
    return i + 3;
  }
  n->name = md_identifier(t, i);
  n->end = md_tok(t, i)->end;
  n->rewrite = md_tok(t, i)->type != MD_QUOTED;
  return i + 1;
}

// The statement with the names quoted and without their database
static GString *md_rewrite_names(const gchar *text, gsize len, struct md_name *a, struct md_name *b)
{
  GString        *s = g_string_sized_new(len + 16);
  gsize           from = 0;
  struct md_name *names[2] = {a, b};
  if (b && a && b->start < a->start)
  {
    names[0] = b;
    names[1] = a;
  }
  for (guint i = 0; i < 2; i++)
  {
    struct md_name *n = names[i];
    if (!n || !n->rewrite)
      continue;
    gchar *q = md_quote(n->name);
    g_string_append_len(s, text + from, n->start - from);
    g_string_append(s, q);
    g_free(q);
    from = n->end;
  }
  g_string_append_len(s, text + from, len - from);
  return s;
}

/* ── files ───────────────────────────────────────────────────────────────── */

struct md_file
{
  gchar   *filename;
  gchar   *key;   // of a data file: db.table
  GString *text;  // written when it is complete
  FILE    *file;  // data files
  guint64  size;
  guint    semicolons;  // the delimiter in effect: that many ;
  gboolean push_on_finalize;
  gboolean alter_database;  // ALTER DATABASE was run before its last object
  gboolean pushed;
  gboolean table_definition;  // parsed by myloader, which knows no DELIMITER
};

struct md_header_setting
{
  gchar   *key;
  gchar   *assignment;
  guint    version;
  gboolean mariadb;
  gboolean executable;
};

struct md_context
{
  gchar   *body;
  gboolean alter_database;
};

struct mysqldump_stream
{
  GPtrArray       *header;  // struct md_header_setting
  gboolean         header_phase;
  gboolean         dump_header_seen;  // the header saved the settings in @OLD_ variables
  gboolean         header_defaults_done;
  GPtrArray       *context;  // struct md_context, for the next object
  struct md_file  *current;  // the file of the last object, that gets the footers
  GHashTable      *deferred_by_name;
  GPtrArray       *deferred;    // triggers, routines, events and sequences, written at the end
  GHashTable      *data_files;  // db.table -> open data file
  GPtrArray       *data_order;  // the open data files, in the order they were opened
  GHashTable      *data_parts;
  GHashTable      *written;         // filenames
  GHashTable      *databases;       // real name
  GHashTable      *placeholders;    // filenames of the view placeholders
  GHashTable      *filename_names;  // real name -> name in the filenames
  guint            masquerade_number;
  gchar           *database;  // of the last USE
  guint64          routed;
  guint            warnings;
  gboolean         users_warned, replication_warned;
  struct md_tokens t;
};

static void md_header_setting_free(gpointer p)
{
  struct md_header_setting *h = p;
  g_free(h->key);
  g_free(h->assignment);
  g_free(h);
}

static void md_context_free(gpointer p)
{
  struct md_context *c = p;
  g_free(c->body);
  g_free(c);
}

static void md_header_set(struct mysqldump_stream *m, const gchar *key, const gchar *assignment, guint version, gboolean mariadb, gboolean executable)
{
  struct md_header_setting *h = NULL;
  for (guint i = 0; i < m->header->len && !h; i++)
    if (!g_ascii_strcasecmp(((struct md_header_setting *)g_ptr_array_index(m->header, i))->key, key))
      h = g_ptr_array_index(m->header, i);
  if (!h)
  {
    h = g_new0(struct md_header_setting, 1);
    h->key = g_strdup(key);
    g_ptr_array_add(m->header, h);
  }
  g_free(h->assignment);
  h->assignment = g_strdup(assignment);
  h->version = version;
  h->mariadb = mariadb;
  h->executable = executable;
}

static gboolean md_header_has(struct mysqldump_stream *m, const gchar *key)
{
  for (guint i = 0; i < m->header->len; i++)
    if (!g_ascii_strcasecmp(((struct md_header_setting *)g_ptr_array_index(m->header, i))->key, key))
      return TRUE;
  return FALSE;
}

// The session settings at the top of every file. The table definitions are
// parsed by myloader, which expects them as /*!40... SET ... */;
static void md_append_header(struct mysqldump_stream *m, GString *s, gboolean table_definition)
{
  if (!m->header_defaults_done)
  {
    m->header_defaults_done = TRUE;
    // What mysqldump writes the dump in, when the header was left out (--compact)
    if (!md_header_has(m, "NAMES"))
    {
      g_message("The mysqldump stream does not set the character set (--skip-set-charset or --compact): it is restored with SET NAMES utf8mb4, the default of mysqldump");
      md_header_set(m, "NAMES", "NAMES utf8mb4", 40101, FALSE, TRUE);
    }
    if (!m->dump_header_seen && !md_header_has(m, "TIME_ZONE"))
    {
      g_message("The mysqldump stream has no header (--compact): it is restored with TIME_ZONE='+00:00', the default of mysqldump (--tz-utc)");
      md_header_set(m, "TIME_ZONE", "TIME_ZONE='+00:00'", 40103, FALSE, TRUE);
    }
  }
  for (guint i = 0; i < m->header->len; i++)
  {
    struct md_header_setting *h = g_ptr_array_index(m->header, i);
    if (table_definition)
    {
      // MariaDB only or newer than MySQL 8: not needed to create a table
      if (h->mariadb || h->version >= 100000)
        continue;
      g_string_append_printf(s, "/*!40101 SET %s */;\n", h->assignment);
    }
    else if (h->executable)
      g_string_append_printf(s, "/*%s!%u SET %s */;\n", h->mariadb ? "M" : "", h->version, h->assignment);
    else
      g_string_append_printf(s, "SET %s;\n", h->assignment);
  }
}

static void md_write(struct md_file *f, const gchar *str, gsize len)
{
  if (f->text)
    g_string_append_len(f->text, str, len);
  else if (fwrite(str, 1, len, f->file) != len)
    m_critical("Error writing %s: %s", f->filename, g_strerror(errno));
  f->size += len;
}

// The statement, with a delimiter of as many ; as needed: myloader sends the
// delimiter to the server, which accepts only ;
static void md_write_statement(struct md_file *f, const gchar *body, gsize len, const gchar *rest, gsize rest_len)
{
  guint        k = 1;
  const gchar *parts[2] = {body, rest};
  gsize        lens[2] = {len, rest_len};
  for (guint part = 0; part < 2; part++)
  {
    const gchar *p = parts[part], *end = parts[part] + lens[part];
    while (p && (p = memchr(p, '\n', end - p)))
    {
      // a line that ends with ; inside the statement
      guint        n = 0;
      const gchar *q = p;
      while (q > parts[part] && q[-1] == ';')
      {
        n++;
        q--;
      }
      if (n + 1 > k)
        k = n + 1;
      p++;
    }
  }
  if (f->table_definition)
    k = 1;
  else if (k > MYSQLDUMP_MAX_SEMICOLONS)
  {
    g_warning("mysqldump stream: %s has a line that ends with %u ;, which myloader cannot tell from the end of the statement", f->filename, k - 1);
    k = MYSQLDUMP_MAX_SEMICOLONS;
  }
  if (k != f->semicolons)
  {
    gchar *d = g_strdup_printf("DELIMITER %.*s\n", k, ";;;;");
    md_write(f, d, strlen(d));
    g_free(d);
    f->semicolons = k;
  }
  md_write(f, body, len);
  if (rest_len)
    md_write(f, rest, rest_len);
  md_write(f, ";;;;", k);
  md_write(f, "\n", 1);
}

static void md_write_gstring_statement(struct md_file *f, GString *s)
{
  md_write_statement(f, s->str, s->len, NULL, 0);
}

static void md_write_string_statement(struct md_file *f, const gchar *s)
{
  md_write_statement(f, s, strlen(s), NULL, 0);
}

static struct md_file *md_file_new(struct mysqldump_stream *m, gchar *filename, gboolean in_memory, gboolean table_definition)
{
  struct md_file *f = g_new0(struct md_file, 1);
  f->filename = filename;
  f->semicolons = 1;
  f->table_definition = table_definition;
  GString *header = g_string_sized_new(256);
  md_append_header(m, header, table_definition);
  if (in_memory)
  {
    f->text = header;
    f->size = header->len;
  }
  else
  {
    gchar *path = g_build_filename(directory, filename, NULL);
    f->file = g_fopen(path, "w");
    if (!f->file)
      m_critical("Cannot create %s: %s", path, g_strerror(errno));
    g_free(path);
    md_write(f, header->str, header->len);
    g_string_free(header, TRUE);
  }
  return f;
}

static void md_file_push(struct mysqldump_stream *m, struct md_file *f)
{
  if (f->pushed)
    return;
  f->pushed = TRUE;
  if (f->semicolons != 1)
    md_write(f, "DELIMITER ;\n", 12);
  if (f->text)
  {
    gchar *path = g_build_filename(directory, f->filename, NULL);
    FILE  *file = g_fopen(path, "w");
    if (!file || fwrite(f->text->str, 1, f->text->len, file) != f->text->len || fclose(file))
      m_critical("Cannot write %s: %s", path, g_strerror(errno));
    g_free(path);
  }
  else if (fclose(f->file))
    m_critical("Cannot write %s: %s", f->filename, g_strerror(errno));
  f->file = NULL;
  g_hash_table_add(m->written, g_strdup(f->filename));
  trace("mysqldump stream: %s completed", f->filename);
  process_filename_push(f->filename);
}

static void md_file_free(gpointer p)
{
  struct md_file *f = p;
  if (f->text)
    g_string_free(f->text, TRUE);
  g_free(f->filename);
  g_free(f->key);
  g_free(f);
}

// Writes a file made of the header and one statement
static void md_write_file(struct mysqldump_stream *m, gchar *filename, gboolean table_definition, GString *statement)
{
  struct md_file *f = md_file_new(m, filename, TRUE, table_definition);
  md_write_gstring_statement(f, statement);
  md_file_push(m, f);
  md_file_free(f);
}

/* ── objects ─────────────────────────────────────────────────────────────── */

// Names that cannot be used in a filename are replaced, as mydumper does, by
// mydumper_N: myloader reads the real name from the CREATE statement
static const gchar *md_name_in_filename(struct mysqldump_stream *m, const gchar *real_name)
{
  gchar *name = g_hash_table_lookup(m->filename_names, real_name);
  if (name)
    return name;
  if (!*real_name || strpbrk(real_name, "./\\`\n\r") || g_str_has_prefix(real_name, "mydumper_"))
    name = g_strdup_printf("mydumper_mysqldump_%u", m->masquerade_number++);
  else
    name = g_strdup(real_name);
  g_hash_table_insert(m->filename_names, g_strdup(real_name), name);
  return name;
}

// @return the name in the filenames of the database: the one that qualifies
// the object, or the one of the last USE, or -B. Its schema-create file is
// written if the dump did not have CREATE DATABASE (--no-create-db)
static const gchar *md_database(struct mysqldump_stream *m, const gchar *db)
{
  if (!db)
    db = m->database;
  if (!db)
  {
    if (target_db && !strchr(target_db, ':'))
      db = target_db;
    else
      m_critical("The mysqldump stream does not say which database it holds (it was not taken with --databases or --all-databases): use -B to name the database where it must be restored");
  }
  const gchar *in_filename = md_name_in_filename(m, db);
  if (!g_hash_table_contains(m->databases, db))
  {
    g_hash_table_add(m->databases, g_strdup(db));
    gchar   *q = md_quote(db);
    GString *create = g_string_new(NULL);
    g_string_printf(create, "CREATE DATABASE IF NOT EXISTS %s", q);
    md_write_file(m, g_strdup_printf("%s-schema-create.sql", in_filename), FALSE, create);
    g_string_free(create, TRUE);
    g_free(q);
  }
  return in_filename;
}

static void md_close_data_file(struct mysqldump_stream *m, struct md_file *f)
{
  md_file_push(m, f);
  g_hash_table_remove(m->data_files, f->key);
  g_ptr_array_remove(m->data_order, f);
}

// in the order they were opened
static void md_close_data_files(struct mysqldump_stream *m)
{
  while (m->data_order->len)
    md_close_data_file(m, g_ptr_array_index(m->data_order, 0));
}

// A statement that creates an object or adds data: the context of the
// previous object is over
static void md_object(struct mysqldump_stream *m, gboolean data)
{
  m->header_phase = FALSE;
  m->routed++;
  if (m->current && m->current->push_on_finalize)
  {
    md_file_push(m, m->current);
    md_file_free(m->current);
  }
  m->current = NULL;
  if (!data)
    md_close_data_files(m);
}

static void md_drop_context(struct mysqldump_stream *m)
{
  g_ptr_array_set_size(m->context, 0);
}

static void md_write_context(struct mysqldump_stream *m, struct md_file *f)
{
  for (guint i = 0; i < m->context->len; i++)
  {
    struct md_context *c = g_ptr_array_index(m->context, i);
    md_write_string_statement(f, c->body);
    if (c->alter_database)
      f->alter_database = TRUE;
  }
  md_drop_context(m);
}

// Triggers, routines, events and sequences are written at the end, a file
// per table or database, whatever the order they come in
static struct md_file *md_deferred_file(struct mysqldump_stream *m, gchar *filename)
{
  struct md_file *f = g_hash_table_lookup(m->deferred_by_name, filename);
  if (f && f->pushed)
  {
    g_warning("mysqldump stream: %s was already sent to restore, the statement is ignored", filename);
    g_free(filename);
    return NULL;
  }
  if (f)
  {
    g_free(filename);
    return f;
  }
  f = md_file_new(m, filename, TRUE, FALSE);
  g_hash_table_insert(m->deferred_by_name, g_strdup(filename), f);
  g_ptr_array_add(m->deferred, f);
  return f;
}

static gboolean md_already_written(struct mysqldump_stream *m, gchar *filename, const gchar *what)
{
  if (!g_hash_table_contains(m->written, filename))
    return FALSE;
  g_warning("mysqldump stream: %s %s is twice in the stream, only the first one is restored", what, filename);
  g_free(filename);
  return TRUE;
}

static void md_ignored(struct mysqldump_stream *m, const gchar *body, gsize len)
{
  if (m->warnings++ >= MYSQLDUMP_MAX_WARNINGS)
    return;
  gchar *s = g_strndup(body, len > 120 ? 120 : len);
  for (gchar *p = s; *p; p++)
    if (*p == '\n' || *p == '\r')
      *p = ' ';
  g_warning("mysqldump stream: statement ignored: %s%s", s, len > 120 ? "..." : "");
  g_free(s);
  if (m->warnings == MYSQLDUMP_MAX_WARNINGS)
    g_warning("mysqldump stream: no more ignored statements will be reported");
}

static void md_create_database(struct mysqldump_stream *m, struct md_name *n, GString *statement)
{
  md_object(m, FALSE);
  md_drop_context(m);
  if (g_hash_table_contains(m->databases, n->name))
    return;
  g_hash_table_add(m->databases, g_strdup(n->name));
  md_write_file(m, g_strdup_printf("%s-schema-create.sql", md_name_in_filename(m, n->name)), FALSE, statement);
}

static void md_create_table(struct mysqldump_stream *m, struct md_name *n, GString *statement)
{
  md_object(m, FALSE);
  md_drop_context(m);
  const gchar *db = md_database(m, n->db);
  gchar       *filename = g_strdup_printf("%s.%s-schema.sql", db, md_name_in_filename(m, n->name));
  if (md_already_written(m, filename, "the table"))
    return;
  md_write_file(m, filename, TRUE, statement);
}

// The placeholder of a view: a table with its columns, that lets views that
// use other views be created in any order. mysqldump writes a CREATE VIEW
// with constant columns, or a CREATE TABLE in old versions
static void md_view_placeholder(struct mysqldump_stream *m, struct md_name *n, gboolean is_table, guint from)
{
  struct md_tokens *t = &m->t;
  GString          *columns = g_string_new(NULL);
  guint             depth = 0, i;
  gboolean          after_select = FALSE;
  for (i = from; i < t->tokens->len; i++)
  {
    if (is_table)
    {
      if (md_punct(t, i, '('))
        depth++;
      else if (md_punct(t, i, ')'))
        depth--;
      else if (depth == 1 && (md_punct(t, i - 1, '(') || md_punct(t, i - 1, ',')) && md_is_name(t, i) &&
               !md_is(t, i, "PRIMARY") && !md_is(t, i, "KEY") && !md_is(t, i, "UNIQUE") && !md_is(t, i, "INDEX") &&
               !md_is(t, i, "CONSTRAINT") && !md_is(t, i, "FULLTEXT") && !md_is(t, i, "SPATIAL") && !md_is(t, i, "CHECK"))
      {
        gchar *c = md_identifier(t, i), *q = md_quote(c);
        g_string_append_printf(columns, "%s%s int", columns->len ? ",\n" : "", q);
        g_free(c);
        g_free(q);
      }
    }
    else if (md_is(t, i, "SELECT"))
      after_select = TRUE;
    else if (after_select && md_is(t, i, "AS") && md_is_name(t, i + 1))
    {
      gchar *c = md_identifier(t, i + 1), *q = md_quote(c);
      g_string_append_printf(columns, "%s%s int", columns->len ? ",\n" : "", q);
      g_free(c);
      g_free(q);
      i++;
    }
  }
  md_object(m, FALSE);
  md_drop_context(m);
  const gchar *db = md_database(m, n->db);
  gchar       *filename = g_strdup_printf("%s.%s-schema.sql", db, md_name_in_filename(m, n->name));
  if (!columns->len)
  {
    g_warning("mysqldump stream: no columns found in the placeholder of the view %s", n->name);
    g_free(filename);
  }
  else if (!md_already_written(m, filename, "the placeholder of the view"))
  {
    gchar   *q = md_quote(n->name);
    GString *create = g_string_new(NULL);
    g_string_printf(create, "CREATE TABLE IF NOT EXISTS %s(\n%s\n) ENGINE=MEMORY", q, columns->str);
    g_hash_table_add(m->placeholders, g_strdup(filename));
    md_write_file(m, filename, TRUE, create);
    g_string_free(create, TRUE);
    g_free(q);
  }
  g_string_free(columns, TRUE);
}

static void md_create_view(struct mysqldump_stream *m, struct md_name *n, GString *statement)
{
  md_object(m, FALSE);
  const gchar *db = md_database(m, n->db);
  gchar       *filename = g_strdup_printf("%s.%s-schema-view.sql", db, md_name_in_filename(m, n->name));
  if (md_already_written(m, filename, "the view"))
  {
    md_drop_context(m);
    return;
  }
  struct md_file *f = md_file_new(m, filename, TRUE, FALSE);
  // as mydumper: the view replaces its placeholder
  gchar *q = md_quote(n->name), *drop = g_strdup_printf("DROP TABLE IF EXISTS %s", q);
  md_write_string_statement(f, drop);
  g_free(drop);
  drop = g_strdup_printf("DROP VIEW IF EXISTS %s", q);
  md_write_string_statement(f, drop);
  g_free(drop);
  g_free(q);
  md_write_context(m, f);
  md_write_gstring_statement(f, statement);
  f->push_on_finalize = TRUE;
  m->current = f;
}

// Triggers, routines, events, and the statements that go after the data of a table
static void md_post_object(struct mysqldump_stream *m, gchar *filename, const gchar *drop_kind, const gchar *name, GString *statement)
{
  md_object(m, FALSE);
  struct md_file *f = md_deferred_file(m, filename);
  if (!f)
  {
    md_drop_context(m);
    return;
  }
  md_write_context(m, f);
  if (drop_kind)
  {
    gchar *q = md_quote(name), *drop = g_strdup_printf("DROP %s IF EXISTS %s", drop_kind, q);
    md_write_string_statement(f, drop);
    g_free(drop);
    g_free(q);
  }
  md_write_gstring_statement(f, statement);
  m->current = f;
}

static void md_create_sequence(struct mysqldump_stream *m, struct md_name *n, GString *statement)
{
  md_object(m, FALSE);
  const gchar    *db = md_database(m, n->db);
  gchar          *filename = g_strdup_printf("%s.%s-schema-sequence.sql", db, md_name_in_filename(m, n->name));
  struct md_file *f = md_deferred_file(m, filename);
  if (!f)
  {
    md_drop_context(m);
    return;
  }
  gchar *q = md_quote(n->name), *drop = g_strdup_printf("DROP TABLE IF EXISTS %s", q);
  md_write_string_statement(f, drop);
  g_free(drop);
  g_free(q);
  md_write_context(m, f);
  md_write_gstring_statement(f, statement);
  m->current = f;
}

static struct md_file *md_data_file(struct mysqldump_stream *m, const gchar *db, const gchar *table)
{
  gchar          *key = g_strdup_printf("%s.%s", db, table);
  struct md_file *f = g_hash_table_lookup(m->data_files, key);
  if (f && f->size >= MYSQLDUMP_DATA_FILE_SIZE)
  {
    md_close_data_file(m, f);
    f = NULL;
  }
  if (!f)
  {
    if (g_hash_table_size(m->data_files) >= MYSQLDUMP_MAX_OPEN_DATA_FILES)
      md_close_data_files(m);
    guint part = GPOINTER_TO_UINT(g_hash_table_lookup(m->data_parts, key));
    g_hash_table_insert(m->data_parts, g_strdup(key), GUINT_TO_POINTER(part + 1));
    f = md_file_new(m, g_strdup_printf("%s.%05u.sql", key, part), FALSE, FALSE);
    f->key = key;
    g_hash_table_insert(m->data_files, f->key, f);
    g_ptr_array_add(m->data_order, f);
  }
  else
    g_free(key);
  return f;
}

// The data goes as it is, only its table is rewritten if it has to
static void md_insert(struct mysqldump_stream *m, struct md_name *n, const gchar *body, gsize len)
{
  md_object(m, TRUE);
  md_drop_context(m);
  const gchar    *db = md_database(m, n->db);
  struct md_file *f = md_data_file(m, db, md_name_in_filename(m, n->name));
  if (!n->rewrite)
  {
    md_write_statement(f, body, len, NULL, 0);
    return;
  }
  gchar   *q = md_quote(n->name);
  GString *head = g_string_new_len(body, n->start);
  g_string_append(head, q);
  g_free(q);
  md_write_statement(f, head->str, head->len, body + n->end, len - n->end);
  g_string_free(head, TRUE);
}

// SELECT SETVAL(`s`, ...) or DO SETVAL(`s`, ...): the value of a sequence
static void md_setval(struct mysqldump_stream *m, guint name_at, GString *statement)
{
  struct md_tokens *t = &m->t;
  struct md_name    n;
  if (!md_parse_name(t, name_at, &n))
  {
    md_ignored(m, statement->str, statement->len);
    return;
  }
  if (md_is(t, 0, "SELECT"))
  {
    // a SELECT would leave a result to read
    struct md_token *tok = md_tok(t, 0);
    g_string_erase(statement, tok->start, tok->end - tok->start);
    g_string_insert(statement, tok->start, "DO");
    gssize shift = 2 - (gssize)(tok->end - tok->start);
    n.start += shift;
    n.end += shift;
  }
  GString *s = md_rewrite_names(statement->str, statement->len, &n, NULL);
  md_object(m, FALSE);
  md_drop_context(m);
  const gchar    *db = md_database(m, n.db);
  gchar          *filename = g_strdup_printf("%s.%s-schema-sequence.sql", db, md_name_in_filename(m, n.name));
  struct md_file *f = g_hash_table_lookup(m->deferred_by_name, filename);
  g_free(filename);
  if (f && !f->pushed)
  {
    md_write_gstring_statement(f, s);
    md_file_push(m, f);
  }
  else
  {
    // without its CREATE SEQUENCE (--no-create-info)
    md_write_gstring_statement(md_data_file(m, db, md_name_in_filename(m, n.name)), s);
  }
  g_string_free(s, TRUE);
  md_name_clear(&n);
}

/* ── statements by kind ──────────────────────────────────────────────────── */

enum md_variable
{
  MD_VALUE,
  MD_USER_VARIABLE,
  MD_SYSTEM_VARIABLE
};

struct md_assignment
{
  enum md_variable lhs, rhs;
  gchar           *lhs_name, *rhs_name;
  gboolean         global;
  gsize            start, end;
};

// @x, @@x, @@session.x, [SESSION|GLOBAL] x: @return the token after it
static guint md_parse_variable(struct md_tokens *t, guint i, guint end, enum md_variable *kind, gchar **name, gboolean *global)
{
  *kind = MD_VALUE;
  *name = NULL;
  if (md_punct(t, i, '@') && md_punct(t, i + 1, '@'))
  {
    i += 2;
    if (i + 1 < end && md_punct(t, i + 1, '.'))
    {
      if (md_is(t, i, "GLOBAL") || md_is(t, i, "PERSIST") || md_is(t, i, "PERSIST_ONLY"))
        *global = TRUE;
      i += 2;
    }
    if (i < end && md_is_name(t, i))
    {
      *kind = MD_SYSTEM_VARIABLE;
      *name = md_identifier(t, i);
      return i + 1;
    }
    return i;
  }
  if (md_punct(t, i, '@'))
  {
    if (i + 1 < end && (md_is_name(t, i + 1) || md_tok(t, i + 1)->type == MD_STRING))
    {
      *kind = MD_USER_VARIABLE;
      struct md_token *tok = md_tok(t, i + 1);
      *name = tok->type == MD_STRING ? g_strndup(t->text + tok->start + 1, tok->end - tok->start - 2) : md_identifier(t, i + 1);
      return i + 2;
    }
    return i + 1;
  }
  if (md_is(t, i, "GLOBAL") || md_is(t, i, "PERSIST") || md_is(t, i, "PERSIST_ONLY"))
  {
    *global = TRUE;
    i++;
  }
  else if (md_is(t, i, "SESSION") || md_is(t, i, "LOCAL"))
    i++;
  if (i < end && md_is_name(t, i))
  {
    *kind = MD_SYSTEM_VARIABLE;
    *name = md_identifier(t, i);
    return i + 1;
  }
  return i;
}

static gboolean md_name_is(const gchar *name, const gchar *value)
{
  return name && !g_ascii_strcasecmp(name, value);
}

static gboolean md_name_is_old(const gchar *name)
{
  return name && !g_ascii_strncasecmp(name, "OLD_", 4);
}

static void md_set(struct mysqldump_stream *m, const gchar *body, gsize len)
{
  struct md_tokens *t = &m->t;
  md_tokenize(t, body, len, 0);
  guint n = t->tokens->len;
  if (md_is(t, 1, "PASSWORD") || (md_is(t, 1, "DEFAULT") && md_is(t, 2, "ROLE")) || md_is(t, 1, "ROLE"))
  {
    if (!m->users_warned)
      g_warning("mysqldump stream: users and privileges are not restored");
    m->users_warned = TRUE;
    return;
  }
  if (md_is(t, 1, "TRANSACTION") || md_is(t, 2, "TRANSACTION"))
    return;

  GArray  *assignments = g_array_new(FALSE, TRUE, sizeof(struct md_assignment));
  guint    i = 1;
  gboolean drop = FALSE;
  while (i < n)
  {
    guint end = i, depth = 0;
    for (; end < n; end++)
    {
      if (md_punct(t, end, '('))
        depth++;
      else if (md_punct(t, end, ')'))
        depth--;
      else if (!depth && md_punct(t, end, ','))
        break;
    }
    struct md_assignment a;
    memset(&a, 0, sizeof(a));
    a.start = md_tok(t, i)->start;
    a.end = md_tok(t, end - 1)->end;
    if (md_is(t, i, "NAMES") || md_is(t, i, "CHARSET") || (md_is(t, i, "CHARACTER") && md_is(t, i + 1, "SET")))
    {
      a.lhs = MD_SYSTEM_VARIABLE;
      a.lhs_name = g_strdup("NAMES");
    }
    else
    {
      guint j = md_parse_variable(t, i, end, &a.lhs, &a.lhs_name, &a.global);
      if (md_punct(t, j, ':'))
        j++;
      if (md_punct(t, j, '='))
        j++;
      gboolean global_rhs = FALSE;
      if (j < end)
      {
        guint k = md_parse_variable(t, j, end, &a.rhs, &a.rhs_name, &global_rhs);
        if (k != end || (a.rhs != MD_USER_VARIABLE && !(a.rhs == MD_SYSTEM_VARIABLE && md_punct(t, j, '@'))))
        {
          // an expression, not a variable alone
          a.rhs = MD_VALUE;
          g_free(a.rhs_name);
          a.rhs_name = NULL;
        }
      }
    }
    if (a.global || md_name_is(a.lhs_name, "SQL_LOG_BIN") || md_name_is(a.rhs_name, "SQL_LOG_BIN") ||
        md_name_is(a.lhs_name, "AUTOCOMMIT"))
      drop = TRUE;
    if (a.global && md_name_is(a.lhs_name, "GTID_PURGED"))
      g_message("mysqldump stream: SET @@GLOBAL.GTID_PURGED is not restored");
    g_array_append_val(assignments, a);
    i = end + 1;
  }

  guint old_saves = 0, old_restores = 0, saves = 0, restores = 0, values = 0, user_values = 0;
  for (i = 0; i < assignments->len; i++)
  {
    struct md_assignment *a = &g_array_index(assignments, struct md_assignment, i);
    if (a->lhs == MD_USER_VARIABLE && a->rhs == MD_SYSTEM_VARIABLE)
    {
      if (md_name_is_old(a->lhs_name))
        old_saves++;
      else
        saves++;
    }
    else if (a->rhs == MD_USER_VARIABLE && a->lhs == MD_SYSTEM_VARIABLE)
    {
      if (md_name_is_old(a->rhs_name))
        old_restores++;
      else
        restores++;
    }
    else if (a->lhs == MD_SYSTEM_VARIABLE)
      values++;
    else
      user_values++;
  }
  if (old_saves)
  {
    // the header of a dump, also of the next dump of a stream made of several,
    // and mariadb-dump --dump-history, which sets system_versioning_insert_history
    // this way before the data: it stays in the header of the next files
    m->header_phase = TRUE;
    m->dump_header_seen = TRUE;
  }
  if (drop || !assignments->len)
    ;
  else if (old_restores && !(saves + restores + values + user_values))
    ;  // the end of the dump restores what its header saved
  else if (restores && !(saves + values + user_values))
  {
    // the footer of the last object
    if (m->current)
      md_write_statement(m->current, body, len, NULL, 0);
  }
  else if (m->header_phase && !m->context->len && !(saves + restores + user_values))
  {
    for (i = 0; i < assignments->len; i++)
    {
      struct md_assignment *a = &g_array_index(assignments, struct md_assignment, i);
      if (a->lhs != MD_SYSTEM_VARIABLE || a->rhs == MD_USER_VARIABLE)
        continue;
      gchar *assignment = g_strndup(body + a->start, a->end - a->start);
      md_header_set(m, a->lhs_name, assignment, t->version, t->mariadb, t->executable);
      g_free(assignment);
    }
  }
  else if (m->header_phase && !(saves + restores + values))
    ;  // variables of the header that are only used there
  else
  {
    // the context of the next object
    struct md_context *c = g_new0(struct md_context, 1);
    c->body = g_strndup(body, len);
    g_ptr_array_add(m->context, c);
  }
  for (i = 0; i < assignments->len; i++)
  {
    struct md_assignment *a = &g_array_index(assignments, struct md_assignment, i);
    g_free(a->lhs_name);
    g_free(a->rhs_name);
  }
  g_array_free(assignments, TRUE);
}

// ALTER DATABASE changes the collation of the database while its routines are
// created, and restores it after them. The database is the one being restored.
static void md_alter_database(struct mysqldump_stream *m, GString *statement)
{
  struct md_tokens *t = &m->t;
  struct md_name    n;
  memset(&n, 0, sizeof(n));
  if (md_is_name(t, 2) && !md_is(t, 2, "CHARACTER") && !md_is(t, 2, "CHARSET") && !md_is(t, 2, "DEFAULT") &&
      !md_is(t, 2, "COLLATE") && !md_is(t, 2, "ENCRYPTION") && !md_is(t, 2, "READ") && !md_is(t, 2, "COMMENT") &&
      !md_is(t, 2, "UPGRADE"))
  {
    struct md_token *tok = md_tok(t, 2);
    g_string_erase(statement, tok->start, tok->end - tok->start);
  }
  if (m->current && m->current->alter_database)
  {
    md_write_gstring_statement(m->current, statement);
    m->current->alter_database = FALSE;
    return;
  }
  struct md_context *c = g_new0(struct md_context, 1);
  c->body = g_strdup(statement->str);
  c->alter_database = TRUE;
  g_ptr_array_add(m->context, c);
}

static void md_create(struct mysqldump_stream *m, const gchar *body, gsize len)
{
  struct md_tokens *t = &m->t;
  md_tokenize(t, body, len, 0);
  guint    i = 1;
  gboolean view_definition = FALSE;
  for (;;)
  {
    if (md_is(t, i, "OR") && md_is(t, i + 1, "REPLACE"))
      i += 2;
    else if ((md_is(t, i, "ALGORITHM") || md_is(t, i, "DEFINER")) && md_punct(t, i + 1, '='))
    {
      view_definition = TRUE;
      i += 3;
      if (md_punct(t, i, '@'))
        i += 2;
      else if (md_punct(t, i, '('))
        i += 2;  // CURRENT_USER()
    }
    else if (md_is(t, i, "SQL") && md_is(t, i + 1, "SECURITY"))
    {
      view_definition = TRUE;
      i += 3;
    }
    else if (md_is(t, i, "AGGREGATE") || md_is(t, i, "TEMPORARY") || md_is(t, i, "UNIQUE") || md_is(t, i, "NONBLOCKING"))
      i++;
    else
      break;
  }
  guint kind = i++, kind_end = kind;
  if (md_is(t, kind, "PACKAGE") && md_is(t, i, "BODY"))
    kind_end = i++;
  if (md_is(t, i, "IF") && md_is(t, i + 1, "NOT") && md_is(t, i + 2, "EXISTS"))
    i += 3;
  struct md_name n;
  guint          next = md_parse_name(t, i, &n);
  GString       *statement = NULL;
  if (!next)
  {
    md_ignored(m, body, len);
    return;
  }
  if (md_is(t, kind, "DATABASE") || md_is(t, kind, "SCHEMA"))
  {
    statement = g_string_new_len(body, len);
    md_create_database(m, &n, statement);
  }
  else if (md_is(t, kind, "TABLE"))
  {
    if (t->executable && t->version == 50001)
      md_view_placeholder(m, &n, TRUE, next);  // old versions
    else
    {
      statement = md_rewrite_names(body, len, &n, NULL);
      md_create_table(m, &n, statement);
    }
  }
  else if (md_is(t, kind, "VIEW"))
  {
    gchar   *db = n.db ? n.db : m->database;
    gchar   *placeholder = g_strdup_printf("%s.%s-schema.sql", db ? md_name_in_filename(m, db) : "", md_name_in_filename(m, n.name));
    gboolean has_placeholder = g_hash_table_contains(m->placeholders, placeholder);
    g_free(placeholder);
    if (!view_definition && !has_placeholder)
      md_view_placeholder(m, &n, FALSE, next);
    else
    {
      statement = md_rewrite_names(body, len, &n, NULL);
      md_create_view(m, &n, statement);
    }
  }
  else if (md_is(t, kind, "TRIGGER"))
  {
    struct md_name table;
    guint          j = next;
    while (j < t->tokens->len && !md_is(t, j, "ON"))
      j++;
    if (!md_parse_name(t, j + 1, &table))
      md_ignored(m, body, len);
    else
    {
      statement = md_rewrite_names(body, len, &n, &table);
      const gchar *db = md_database(m, table.db ? table.db : n.db);
      md_post_object(m, g_strdup_printf("%s.%s-schema-triggers.sql", db, md_name_in_filename(m, table.name)), "TRIGGER", n.name, statement);
    }
    md_name_clear(&table);
  }
  else if (md_is(t, kind, "PROCEDURE") || md_is(t, kind, "FUNCTION") || md_is(t, kind, "PACKAGE"))
  {
    statement = md_rewrite_names(body, len, &n, NULL);
    gchar *drop_kind = g_ascii_strup(body + md_tok(t, kind)->start, md_tok(t, kind_end)->end - md_tok(t, kind)->start);
    md_post_object(m, g_strdup_printf("%s-schema-routines.sql", md_database(m, n.db)), drop_kind, n.name, statement);
    g_free(drop_kind);
  }
  else if (md_is(t, kind, "EVENT"))
  {
    statement = md_rewrite_names(body, len, &n, NULL);
    md_post_object(m, g_strdup_printf("%s-schema-events.sql", md_database(m, n.db)), "EVENT", n.name, statement);
  }
  else if (md_is(t, kind, "SEQUENCE"))
  {
    statement = md_rewrite_names(body, len, &n, NULL);
    md_create_sequence(m, &n, statement);
  }
  else if (md_is(t, kind, "USER") || md_is(t, kind, "ROLE"))
  {
    if (!m->users_warned)
      g_warning("mysqldump stream: users and privileges are not restored");
    m->users_warned = TRUE;
  }
  else
    md_ignored(m, body, len);
  if (statement)
    g_string_free(statement, TRUE);
  md_name_clear(&n);
}

static void md_alter(struct mysqldump_stream *m, const gchar *body, gsize len)
{
  struct md_tokens *t = &m->t;
  md_tokenize(t, body, len, 0);
  if (md_is(t, 1, "DATABASE") || md_is(t, 1, "SCHEMA"))
  {
    GString *statement = g_string_new_len(body, len);
    md_alter_database(m, statement);
    g_string_free(statement, TRUE);
    return;
  }
  struct md_name n;
  guint          i = 1;
  if (md_is(t, i, "ONLINE") || md_is(t, i, "IGNORE"))
    i++;
  if (!md_is(t, i, "TABLE") || !md_parse_name(t, i + 1, &n))
  {
    md_ignored(m, body, len);
    return;
  }
  guint last = t->tokens->len - 1;
  if (md_is(t, last, "KEYS") && (md_is(t, last - 1, "DISABLE") || md_is(t, last - 1, "ENABLE")))
  {
    md_name_clear(&n);
    return;
  }
  // mysqlpump adds the secondary indexes after the data: they go to the
  // statements that are run after the data of the table
  GString     *statement = md_rewrite_names(body, len, &n, NULL);
  const gchar *db = md_database(m, n.db);
  md_post_object(m, g_strdup_printf("%s.%s-schema-triggers.sql", db, md_name_in_filename(m, n.name)), NULL, NULL, statement);
  m->current = NULL;
  g_string_free(statement, TRUE);
  md_name_clear(&n);
}

static void md_statement(struct mysqldump_stream *m, const gchar *body, gsize len)
{
  struct md_tokens *t = &m->t;
  md_tokenize(t, body, len, 8);
  if (!t->tokens->len)
    return;
  if (md_is(t, 0, "SET"))
    md_set(m, body, len);
  else if (md_is(t, 0, "INSERT") || md_is(t, 0, "REPLACE"))
  {
    md_tokenize(t, body, len, 16);
    guint i = 1;
    while (md_is(t, i, "LOW_PRIORITY") || md_is(t, i, "DELAYED") || md_is(t, i, "HIGH_PRIORITY") || md_is(t, i, "IGNORE"))
      i++;
    if (md_is(t, i, "INTO"))
      i++;
    struct md_name n;
    if (md_parse_name(t, i, &n))
      md_insert(m, &n, body, len);
    else
      md_ignored(m, body, len);
    md_name_clear(&n);
  }
  else if (md_is(t, 0, "CREATE"))
    md_create(m, body, len);
  else if (md_is(t, 0, "USE"))
  {
    struct md_name n;
    if (md_parse_name(t, 1, &n))
    {
      m->header_phase = FALSE;
      g_free(m->database);
      m->database = g_strdup(n.name);
      md_database(m, n.name);
    }
    md_name_clear(&n);
  }
  else if (md_is(t, 0, "ALTER"))
    md_alter(m, body, len);
  else if ((md_is(t, 0, "SELECT") || md_is(t, 0, "DO")) && md_is(t, 1, "SETVAL") && md_punct(t, 2, '('))
  {
    md_tokenize(t, body, len, 0);
    GString *statement = g_string_new_len(body, len);
    md_setval(m, 3, statement);
    g_string_free(statement, TRUE);
  }
  else if (md_is(t, 0, "GRANT") || md_is(t, 0, "REVOKE"))
  {
    if (!m->users_warned)
      g_warning("mysqldump stream: users and privileges are not restored");
    m->users_warned = TRUE;
  }
  else if (md_is(t, 0, "CHANGE") || ((md_is(t, 0, "START") || md_is(t, 0, "STOP") || md_is(t, 0, "RESET")) &&
                                        (md_is(t, 1, "SLAVE") || md_is(t, 1, "REPLICA"))))
  {
    if (!m->replication_warned)
      g_message("mysqldump stream: the replication statements (--source-data, --dump-replica) are not run");
    m->replication_warned = TRUE;
  }
  else if (md_is(t, 0, "DROP") || md_is(t, 0, "LOCK") || md_is(t, 0, "UNLOCK") || md_is(t, 0, "COMMIT") ||
           md_is(t, 0, "BEGIN") || md_is(t, 0, "START") || md_is(t, 0, "ROLLBACK") || md_is(t, 0, "FLUSH") ||
           md_is(t, 0, "PREPARE") || md_is(t, 0, "EXECUTE") || md_is(t, 0, "DEALLOCATE") || md_is(t, 0, "SELECT") ||
           md_is(t, 0, "DO"))
    // myloader decides DROP TABLE (--drop-table) and the transactions; the
    // rest is for a single session (SELECT, PREPARE: Percona Server bulk load)
    trace("mysqldump stream: statement left out: %.*s", (int)(len > 60 ? 60 : len), body);
  else
    md_ignored(m, body, len);
}

/* ── stream ──────────────────────────────────────────────────────────────── */

static void md_trim_body(const gchar *s, gsize *len)
{
  while (*len && g_ascii_isspace(s[*len - 1]))
    (*len)--;
}

void process_mysqldump_stream(FILE *in)
{
  struct mysqldump_stream m;
  memset(&m, 0, sizeof(m));
  m.header = g_ptr_array_new_with_free_func(md_header_setting_free);
  m.header_phase = TRUE;
  m.context = g_ptr_array_new_with_free_func(md_context_free);
  m.deferred_by_name = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
  m.deferred = g_ptr_array_new_with_free_func(md_file_free);
  m.data_files = g_hash_table_new(g_str_hash, g_str_equal);
  m.data_order = g_ptr_array_new_with_free_func(md_file_free);
  m.data_parts = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
  m.written = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
  m.databases = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
  m.placeholders = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
  m.filename_names = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, g_free);
  m.t.tokens = g_array_new(FALSE, FALSE, sizeof(struct md_token));

  // There is no metadata in a mysqldump stream
  gchar *metadata_path = g_build_filename(directory, "metadata.header", NULL);
  if (!g_file_set_contents(metadata_path, "# mysqldump stream\n[config]\nquote-character = BACKTICK\n", -1, NULL))
    m_critical("Cannot create %s", metadata_path);
  g_free(metadata_path);
  process_filename_push("metadata.header");

  struct md_lexer l;
  memset(&l, 0, sizeof(l));
  l.stmt = g_string_sized_new(65536);
  l.delimiter = g_strdup(";");
  gchar   *line = NULL;
  size_t   capacity = 0;
  ssize_t  len;
  gboolean first_line = TRUE;
  while ((len = getline(&line, &capacity, in)) != -1)
  {
    if (!l.has_code && !l.quote && !l.in_comment)
    {
      const gchar *p = line;
      while (*p == ' ' || *p == '\t')
        p++;
      if (first_line && *p == '<')
        m_critical("The mysqldump stream is XML (--xml): only SQL dumps can be restored");
      if (*p == '\n' || *p == '\r' || !*p)
        continue;
      first_line = FALSE;
      if (!g_ascii_strncasecmp(p, "DELIMITER", 9) && g_ascii_isspace(p[9]) && !l.stmt->len)
      {
        gchar *d = g_strstrip(g_strdup(p + 10));
        if (*d)
        {
          g_free(l.delimiter);
          l.delimiter = d;
        }
        else
          g_free(d);
        continue;
      }
      if (!l.stmt->len && md_line_comment(p, p + strlen(p)))
        continue;
    }
    g_string_append_len(l.stmt, line, len);
    if (line[len - 1] != '\n')
      g_string_append_c(l.stmt, '\n');
    while (md_lexer_scan(&l))
    {
      gsize body_len = l.body_end;
      md_trim_body(l.stmt->str, &body_len);
      md_statement(&m, l.stmt->str, body_len);
      md_lexer_reset(&l, l.stmt_end);
      // what is left of the line, if it is not only blanks
      const gchar *p = l.stmt->str;
      while (*p && g_ascii_isspace(*p))
        p++;
      if (!*p)
        g_string_set_size(l.stmt, 0);
    }
    if (!l.has_code && !l.quote && !l.in_comment && !l.executable)
    {
      // comments only, as the MariaDB sandbox line
      g_string_set_size(l.stmt, 0);
      l.scanned = 0;
    }
  }
  if (ferror(in))
    m_critical("Error reading the mysqldump stream: %s", g_strerror(errno));
  if (l.has_code)
    m_critical("The mysqldump stream ends inside a statement: it is incomplete");
  md_object(&m, FALSE);
  m.routed--;
  for (guint i = 0; i < m.deferred->len; i++)
    md_file_push(&m, g_ptr_array_index(m.deferred, i));
  if (!m.routed)
    m_critical("No table, view, routine nor event was found in the mysqldump stream");

  g_free(line);
  g_string_free(l.stmt, TRUE);
  g_free(l.delimiter);
  g_ptr_array_free(m.header, TRUE);
  g_ptr_array_free(m.context, TRUE);
  g_hash_table_destroy(m.deferred_by_name);
  g_ptr_array_free(m.deferred, TRUE);
  g_hash_table_destroy(m.data_files);
  g_ptr_array_free(m.data_order, TRUE);
  g_hash_table_destroy(m.data_parts);
  g_hash_table_destroy(m.written);
  g_hash_table_destroy(m.databases);
  g_hash_table_destroy(m.placeholders);
  g_hash_table_destroy(m.filename_names);
  g_array_free(m.t.tokens, TRUE);
  g_free(m.database);
}
