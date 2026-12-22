// Issue #2469: --skip-indexes and --skip-constraints take element types and
// names. split_create_table_statement() leaves out what they match;
// global_process_create_table_statement() is the split of before #2469, whose
// expected statements were captured from myloader before #2469.
#include <glib.h>
#include <string.h>

#include "common.h"

GList       *optimize_key_engines = NULL;
gchar        identifier_quote_character = BACKTICK;
const char  *identifier_quote_character_str = "`";
extern guint optimize_keys_batchsize;

#define COLUMNS                                     \
  "CREATE TABLE `t_all` (\n"                        \
  "  `id` int NOT NULL AUTO_INCREMENT,\n"           \
  "  `u` int DEFAULT NULL,\n"                       \
  "  `s` int DEFAULT NULL,\n"                       \
  "  `p` int DEFAULT NULL,\n"                       \
  "  `title` varchar(100) DEFAULT NULL,\n"          \
  "  `body` text,\n"                                \
  "  `g` point NOT NULL /*!80003 SRID 0 */,\n"      \
  "  `v` int DEFAULT NULL,\n"
#define PK "  PRIMARY KEY (`id`)"
#define UK "  UNIQUE KEY `uk_u` (`u`)"
#define K_S "  KEY `k_s` (`s`)"
#define K_ID_S "  KEY `k_id_s` (`id`,`s`)"
#define SP "  SPATIAL KEY `sp_g` (`g`)"
#define K_FK "  KEY `fk_p` (`p`)"
#define FT1 "  FULLTEXT KEY `ft_title` (`title`)"
#define FT2 "  FULLTEXT KEY `ft_body` (`body`)"
#define FK "  CONSTRAINT `fk_p` FOREIGN KEY (`p`) REFERENCES `parent` (`id`)"
#define CHK "  CONSTRAINT `chk_v` CHECK ((`v` > 0))"
#define OPTIONS ") ENGINE=InnoDB AUTO_INCREMENT=3 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;\n"
#define T_ALL COLUMNS PK ",\n" UK ",\n" K_S ",\n" K_ID_S ",\n" SP ",\n" K_FK ",\n" FT1 ",\n" FT2 ",\n" FK ",\n" CHK "\n" OPTIONS

#define ALTER "ALTER TABLE `t` "
#define ADD(e) "\n ADD" e
#define END ";\n"
#define NO_ELEMENTS ALTER END
static void check_old(gboolean keep_check, guint batchsize, const gchar *create, const gchar *indexes, const gchar *constraints)
{
  gchar   *s = g_strdup(T_ALL);
  GString *c = g_string_new(NULL), *i = g_string_new(NULL), *k = g_string_new(NULL);
  gchar    table[] = "t";
  optimize_keys_batchsize = batchsize;
  int flag = global_process_create_table_statement(s, c, i, k, table, TRUE, keep_check, NULL, NULL);
  g_assert_cmpstr(c->str, ==, create);
  g_assert_cmpstr(i->str, ==, indexes);
  g_assert_cmpstr(k->str, ==, constraints);
  g_assert_cmpint(flag, ==, IS_TRX_TABLE | IS_ALTER_TABLE_PRESENT | INCLUDE_CONSTRAINT);
  g_string_free(c, TRUE);
  g_string_free(i, TRUE);
  g_string_free(k, TRUE);
  g_free(s);
}

static struct skip_filter *filter(const gchar *value, guint family)
{
  struct skip_filter *f = g_new0(struct skip_filter, 1);
  gchar              *error = NULL;
  if (!parse_skip_filter(value, family, f, &error))
    g_error("%s: %s", value, error);
  return f;
}

// check_skip(moved types, skip-indexes or NULL, skip-constraints or NULL,
// create, indexes, constraints, flag, names expected in matched_names)
static void check_skip(guint moved, const gchar *indexes_value, const gchar *constraints_value, const gchar *create, const gchar *indexes, const gchar *constraints, int expected_flag, const gchar *matched)
{
  gchar              *s = g_strdup(T_ALL);
  GString            *c = g_string_new(NULL), *i = g_string_new(NULL), *k = g_string_new(NULL);
  gchar               table[] = "t";
  struct skip_filter *fi = indexes_value ? filter(indexes_value, ELEMENT_INDEX_TYPES) : NULL;
  struct skip_filter *fc = constraints_value ? filter(constraints_value, ELEMENT_CONSTRAINT_TYPES) : NULL;
  GHashTable         *m = g_hash_table_new(g_str_hash, g_str_equal);
  optimize_keys_batchsize = 0;
  int flag = split_create_table_statement(s, c, i, k, table, moved, fi, fc, m, NULL, NULL);
  g_assert_cmpstr(c->str, ==, create);
  g_assert_cmpstr(i->str, ==, indexes);
  g_assert_cmpstr(k->str, ==, constraints);
  g_assert_cmpint(flag, ==, expected_flag);
  GString *names = g_string_new(NULL);
  for (struct skip_filter *f = fi; f; f = f == fi ? fc : NULL)
    for (GList *l = f->names; l; l = l->next)
      if (g_hash_table_contains(m, l->data))
        g_string_append_printf(names, "%s%s", names->len ? "," : "", (gchar *)l->data);
  g_assert_cmpstr(names->str, ==, matched);
  g_string_free(names, TRUE);
  g_hash_table_destroy(m);
  g_string_free(c, TRUE);
  g_string_free(i, TRUE);
  g_string_free(k, TRUE);
  g_free(s);
}

static void check_parse(const gchar *value, guint family, gboolean ok, guint types, const gchar *names, const gchar *canonical)
{
  struct skip_filter f;
  gchar             *error = NULL;
  g_assert_cmpint(parse_skip_filter(value, family, &f, &error), ==, ok);
  if (!ok)
  {
    g_assert_nonnull(error);
    g_assert_null(f.names);
    g_free(error);
    return;
  }
  g_assert_null(error);
  g_assert_cmpuint(f.types, ==, types);
  GString *n = g_string_new(NULL);
  for (GList *l = f.names; l; l = l->next)
    g_string_append_printf(n, "%s[%s]", n->len ? "," : "", (gchar *)l->data);
  g_assert_cmpstr(n->str, ==, names);
  g_assert_cmpstr(f.value, ==, canonical);
  g_assert_cmpint(f.all, ==, !g_strcmp0(canonical, "1"));
  g_string_free(n, TRUE);
  free_skip_filter(&f);
}

int main(void)
{
  optimize_key_engines = g_list_append(NULL, g_strdup("InnoDB"));
  const guint I = ELEMENT_INDEX_TYPES, C = ELEMENT_CONSTRAINT_TYPES;

  // No value, 1 and true: everything, as before #2469; 0 and false: nothing
  check_parse(NULL, I, TRUE, I, "", "1");
  check_parse("", C, TRUE, C, "", "1");
  check_parse("1", I, TRUE, I, "", "1");
  check_parse("TRUE", C, TRUE, C, "", "1");
  check_parse("0", I, TRUE, 0, "", "0");
  check_parse("false", C, TRUE, 0, "", "0");
  // Types, case-insensitive, and names in backticks
  check_parse("fulltext, Spatial", I, TRUE, ELEMENT_FULLTEXT | ELEMENT_SPATIAL, "", "FULLTEXT,SPATIAL");
  check_parse("FULLTEXT,`idx_title`", I, TRUE, ELEMENT_FULLTEXT, "[idx_title]", "FULLTEXT,`idx_title`");
  check_parse("UNIQUE,SECONDARY,FULLTEXT,SPATIAL", I, TRUE, I, "", "UNIQUE,SECONDARY,FULLTEXT,SPATIAL");
  check_parse(" `a, b` , `c``d`,check", C, TRUE, ELEMENT_CHECK, "[a, b],[c`d]", "`a, b`,`c``d`,CHECK");
  check_parse("FOREIGN", C, TRUE, ELEMENT_FOREIGN, "", "FOREIGN");
  // Errors
  check_parse("PRIMARY", I, FALSE, 0, NULL, NULL);
  check_parse("SECONDARY,primary", I, FALSE, 0, NULL, NULL);
  check_parse("FOREIGN", I, FALSE, 0, NULL, NULL);
  check_parse("UNIQUE", C, FALSE, 0, NULL, NULL);
  check_parse("BOGUS", I, FALSE, 0, NULL, NULL);
  check_parse("idx_title", I, FALSE, 0, NULL, NULL);
  check_parse("`idx_title", I, FALSE, 0, NULL, NULL);
  check_parse("`a``", I, FALSE, 0, NULL, NULL);
  check_parse("``", I, FALSE, 0, NULL, NULL);
  check_parse("`a`b", I, FALSE, 0, NULL, NULL);
  check_parse("`a`,,UNIQUE", I, FALSE, 0, NULL, NULL);
  check_parse("UNIQUE,", I, FALSE, 0, NULL, NULL);

  // The elements of a line
  g_assert_cmpuint(create_table_element_type(PK ","), ==, ELEMENT_PRIMARY);
  g_assert_cmpuint(create_table_element_type(UK ","), ==, ELEMENT_UNIQUE);
  g_assert_cmpuint(create_table_element_type("  INDEX `i` (`s`)"), ==, ELEMENT_SECONDARY);
  g_assert_cmpuint(create_table_element_type(FT1 ","), ==, ELEMENT_FULLTEXT);
  g_assert_cmpuint(create_table_element_type(SP ","), ==, ELEMENT_SPATIAL);
  g_assert_cmpuint(create_table_element_type(FK ","), ==, ELEMENT_FOREIGN);
  g_assert_cmpuint(create_table_element_type(CHK), ==, ELEMENT_CHECK);
  g_assert_cmpuint(create_table_element_type("  `KEY` int DEFAULT NULL,"), ==, 0);
  g_assert_null(create_table_element_name(PK ","));
  g_assert_null(create_table_element_name("  `KEY` int DEFAULT NULL,"));
  g_assert_cmpstr(create_table_element_name(UK ","), ==, "uk_u");
  g_assert_cmpstr(create_table_element_name(FK ","), ==, "fk_p");
  g_assert_cmpstr(create_table_element_name(CHK), ==, "chk_v");
  g_assert_cmpstr(create_table_element_name("  KEY `a``b (c)` (`x`)"), ==, "a`b (c)");
  g_assert_cmpstr(create_table_element_name("  CONSTRAINT \"c\" CHECK ((\"a\" > 0))"), ==, "c");
  g_assert_cmpstr(create_table_element_columns(PK ","), ==, "`id`");
  g_assert_cmpstr(create_table_element_columns(K_ID_S ","), ==, "`id`,`s`");
  g_assert_cmpstr(create_table_element_columns(FK ","), ==, "`p`");
  g_assert_cmpstr(create_table_element_columns("  KEY `a(b` (`x`(10),(lower(`y`)))"), ==, "`x`(10),(lower(`y`))");
  g_assert_null(create_table_element_columns(CHK));

  // Before #2469: the CREATE TABLE keeps the PRIMARY KEY, the index on the
  // AUTO_INCREMENT column and the CHECK constraint; one ALTER TABLE has the
  // indexes, a new one for each FULLTEXT index after the first one, and the
  // last one the FOREIGN KEY.
  const gchar *create = COLUMNS PK ",\n" K_ID_S ",\n" CHK "\n" OPTIONS "\n";
  const gchar *indexes = ALTER ADD(UK) "," ADD(K_S) "," ADD(SP) "," ADD(K_FK) "," ADD(FT1) END ALTER ADD(FT2) END;
  const gchar *indexes_batch_2 = ALTER ADD(UK) "," ADD(K_S) END ALTER ADD(SP) "," ADD(K_FK) END ALTER ADD(FT1) END ALTER ADD(FT2) END;
  const gchar *foreign = ALTER ADD(FK) END;
  check_old(TRUE, 0, create, indexes, foreign);
  check_old(TRUE, 2, create, indexes_batch_2, foreign);
  // mydumper and --skip-constraints move the CHECK constraint too
  const gchar *create_no_check = COLUMNS PK ",\n" K_ID_S "\n" OPTIONS "\n";
  const gchar *foreign_check = ALTER ADD(FK) "," ADD(CHK) END;
  check_old(FALSE, 0, create_no_check, indexes, foreign_check);
  check_old(FALSE, 2, create_no_check, indexes_batch_2, foreign_check);

  // myloader: the indexes and the FOREIGN KEYs are moved
  const guint  myloader = ELEMENT_INDEX_TYPES | ELEMENT_FOREIGN;
  const int    TRX = IS_TRX_TABLE, ALT = IS_ALTER_TABLE_PRESENT, CON = INCLUDE_CONSTRAINT;
  // No filter, or one that skips nothing: as before
  check_skip(myloader, NULL, NULL, create, indexes, foreign, TRX | ALT | CON, "");
  check_skip(myloader, "0", "false", create, indexes, foreign, TRX | ALT | CON, "");
  // Every index or constraint, as before #2469; the index on the
  // AUTO_INCREMENT column stays
  check_skip(myloader, "1", NULL, create, NO_ELEMENTS, foreign, TRX | CON, "");
  check_skip(myloader, NULL, "1", create_no_check, indexes, NO_ELEMENTS, TRX | ALT, "");
  check_skip(myloader, "UNIQUE,SECONDARY,FULLTEXT,SPATIAL", "FOREIGN,CHECK", create_no_check, NO_ELEMENTS, NO_ELEMENTS, TRX, "");
  // By type
  check_skip(myloader, "FULLTEXT", NULL, create, ALTER ADD(UK) "," ADD(K_S) "," ADD(SP) "," ADD(K_FK) END, foreign, TRX | ALT | CON, "");
  check_skip(myloader, "unique,spatial", "CHECK", create_no_check, ALTER ADD(K_S) "," ADD(K_FK) "," ADD(FT1) END ALTER ADD(FT2) END, foreign, TRX | ALT | CON, "");
  check_skip(myloader, NULL, "FOREIGN", create, indexes, NO_ELEMENTS, TRX | ALT, "");
  // By name, case-insensitive, mixed with types; a name that matches
  // nothing is not in matched_names
  check_skip(myloader, "`UK_U`,`ft_title`,`nothing`", "`chk_v`", create_no_check,
      ALTER ADD(K_S) "," ADD(SP) "," ADD(K_FK) "," ADD(FT2) END, foreign, TRX | ALT | CON, "UK_U,ft_title,chk_v");
  check_skip(myloader, "SPATIAL,`k_s`", "`fk_p`", create, ALTER ADD(UK) "," ADD(K_FK) "," ADD(FT1) END ALTER ADD(FT2) END, NO_ELEMENTS, TRX | ALT, "k_s,fk_p");
  // The index on the AUTO_INCREMENT column is not skipped (with a warning)
  check_skip(myloader, "`k_id_s`", NULL, create, indexes, foreign, TRX | ALT | CON, "k_id_s");
  // The index of the FOREIGN KEY is skipped (with a warning)
  check_skip(myloader, "`fk_p`", NULL, create, ALTER ADD(UK) "," ADD(K_S) "," ADD(SP) "," ADD(FT1) END ALTER ADD(FT2) END, foreign, TRX | ALT | CON, "fk_p");

  // mydumper: everything stays in the CREATE TABLE but what is skipped
  check_skip(0, "SECONDARY", "`chk_v`", COLUMNS PK ",\n" UK ",\n" K_ID_S ",\n" SP ",\n" FT1 ",\n" FT2 ",\n" FK "\n" OPTIONS "\n",
      NO_ELEMENTS, NO_ELEMENTS, TRX, "chk_v");
  check_skip(0, "1", "1", COLUMNS PK ",\n" K_ID_S "\n" OPTIONS "\n", NO_ELEMENTS, NO_ELEMENTS, TRX, "");
  return 0;
}
