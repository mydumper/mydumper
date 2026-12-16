// Issue #2326: myloader keeps CHECK constraints in the CREATE TABLE and only
// moves the FOREIGN KEY constraints to the ALTER TABLE that runs after the
// data load, as adding a CHECK constraint afterwards rebuilds the table.
#include <glib.h>
#include <string.h>

#include "common.h"

GList      *optimize_key_engines = NULL;
gchar       identifier_quote_character = BACKTICK;
const char *identifier_quote_character_str = "`";

static void check_split(const gchar *statement, gboolean keep_check, const gchar *expected_create, const gchar *expected_constraints, int expect_constraint_flag)
{
  gchar   *s = g_strdup(statement);
  GString *create_table = g_string_new(NULL);
  GString *alter_table = g_string_new(NULL);
  GString *alter_table_constraint = g_string_new(NULL);
  gchar    table[] = "t";
  int      flag = global_process_create_table_statement(s, create_table, alter_table, alter_table_constraint, table, TRUE, keep_check, NULL, NULL);
  g_assert_cmpstr(create_table->str, ==, expected_create);
  g_assert_cmpint(flag & INCLUDE_CONSTRAINT, ==, expect_constraint_flag);
  if (expected_constraints)
    g_assert_cmpstr(alter_table_constraint->str, ==, expected_constraints);
  g_string_free(create_table, TRUE);
  g_string_free(alter_table, TRUE);
  g_string_free(alter_table_constraint, TRUE);
  g_free(s);
}

#define HEAD "CREATE TABLE `t` (\n  `a` int NOT NULL,\n  `p` int DEFAULT NULL,\n  PRIMARY KEY (`a`)"
#define FK "  CONSTRAINT `t_fk` FOREIGN KEY (`p`) REFERENCES `parent` (`id`)"
#define CHK "  CONSTRAINT `t_chk_1` CHECK ((`a` > 0))"
#define TAIL ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;\n"
#define ALTER_FK "ALTER TABLE `t` \n ADD" FK ";\n"

int main(void)
{
  optimize_key_engines = g_list_append(NULL, g_strdup("InnoDB"));

  g_assert_true(is_check_constraint_line(CHK ","));
  g_assert_true(is_check_constraint_line(CHK));
  g_assert_true(is_check_constraint_line("  CONSTRAINT `CONSTRAINT_1` CHECK (`a` > 0)"));
  g_assert_true(is_check_constraint_line("  CONSTRAINT \"c\" CHECK (\"a\" > 0)"));
  g_assert_true(is_check_constraint_line("  CONSTRAINT `a``b` CHECK ((`a` > 0)) /*!80016 NOT ENFORCED */"));
  g_assert_false(is_check_constraint_line(FK ","));
  // A name that looks like a keyword
  g_assert_false(is_check_constraint_line("  CONSTRAINT `CHECK x` FOREIGN KEY (`p`) REFERENCES `parent` (`id`)"));
  g_assert_false(is_check_constraint_line("  CONSTRAINT `checker` FOREIGN KEY (`p`) REFERENCES `CHECK` (`id`)"));
  g_assert_false(is_check_constraint_line("  `CHECK` int DEFAULT NULL,"));

  // FOREIGN KEY and CHECK: only the FOREIGN KEY is moved
  check_split(HEAD ",\n" FK ",\n" CHK "\n" TAIL, TRUE,
      HEAD ",\n" CHK "\n" TAIL "\n", ALTER_FK, INCLUDE_CONSTRAINT);
  // FOREIGN KEY only: unchanged
  check_split(HEAD ",\n" FK "\n" TAIL, TRUE, HEAD "\n" TAIL "\n", ALTER_FK, INCLUDE_CONSTRAINT);
  check_split(HEAD ",\n" FK "\n" TAIL, FALSE, HEAD "\n" TAIL "\n", ALTER_FK, INCLUDE_CONSTRAINT);
  // CHECK only: stays in the CREATE TABLE, no constraint to add later
  check_split(HEAD ",\n" CHK "\n" TAIL, TRUE, HEAD ",\n" CHK "\n" TAIL "\n", NULL, 0);
  // Without keep_check_constraints (mydumper, --skip-constraints) every
  // constraint is moved, as before
  check_split(HEAD ",\n" FK ",\n" CHK "\n" TAIL, FALSE, HEAD "\n" TAIL "\n",
      "ALTER TABLE `t` \n ADD" FK ",\n ADD" CHK ";\n", INCLUDE_CONSTRAINT);
  return 0;
}
