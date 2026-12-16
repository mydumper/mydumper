// Issue #2301: in ANSI mode SHOW CREATE TABLE has no ENGINE=, so the engine a
// table is created with is the target's default_storage_engine, or the one set
// with engine= in the table's section of the configuration file.
#include <glib.h>
#include <string.h>

#include "common.h"

GList *optimize_key_engines = NULL;
gchar       identifier_quote_character = BACKTICK;
const char *identifier_quote_character_str = "`";

static int process(const gchar *statement, const gchar *default_engine)
{
  gchar   *s = g_strdup(statement);
  GString *create_table = g_string_new(NULL);
  GString *alter_table = g_string_new(NULL);
  GString *alter_table_constraint = g_string_new(NULL);
  gchar    table[] = "t";
  int      flag =global_process_create_table_statement(s, create_table, alter_table, alter_table_constraint, table, TRUE, FALSE, NULL, default_engine);
  g_string_free(create_table, TRUE);
  g_string_free(alter_table, TRUE);
  g_string_free(alter_table_constraint, TRUE);
  g_free(s);
  return flag;
}

static void check_engine(const gchar *input, const gchar *engine, const gchar *expected)
{
  GString *statement = g_string_new(input);
  set_create_table_engine(statement, engine);
  g_assert_cmpstr(statement->str, ==, expected);
  g_string_free(statement, TRUE);
}

#define COLUMNS "CREATE TABLE `t` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  PRIMARY KEY (`a`),\n  KEY `b` (`b`)\n"
#define ANSI_COLUMNS "CREATE TABLE \"t\" (\n  \"a\" int NOT NULL,\n  PRIMARY KEY (\"a\")\n"
#define PARTITIONS "/*!50100 PARTITION BY RANGE (`a`)\n(PARTITION p0 VALUES LESS THAN (10) ENGINE = InnoDB,\n PARTITION p1 VALUES LESS THAN MAXVALUE ENGINE = InnoDB) */;\n"

int main(void)
{
  optimize_key_engines = g_list_append(NULL, g_strdup("InnoDB"));
  optimize_key_engines = g_list_append(optimize_key_engines, g_strdup("ROCKSDB"));

  // Engine names are compared case-insensitively
  g_assert_true(is_engine_in_list(optimize_key_engines, "innodb"));
  g_assert_true(is_engine_in_list(optimize_key_engines, "RocksDB"));
  g_assert_false(is_engine_in_list(optimize_key_engines, "MyISAM"));
  g_assert_false(is_engine_in_list(optimize_key_engines, NULL));

  // ENGINE= in the statement decides, whatever the default engine
  g_assert_true(process(COLUMNS ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;\n", NULL) & IS_TRX_TABLE);
  g_assert_true(process(COLUMNS ") ENGINE=rocksdb DEFAULT CHARSET=utf8mb4;\n", NULL) & IS_TRX_TABLE);
  g_assert_true(process(COLUMNS ") ENGINE=InnoDB;\n", NULL) & IS_TRX_TABLE);
  g_assert_false(process(COLUMNS ") ENGINE=MyISAM DEFAULT CHARSET=utf8mb4;\n", "InnoDB") & IS_TRX_TABLE);
  // Without ENGINE= the default engine decides
  g_assert_true(process(ANSI_COLUMNS ");\n", "InnoDB") & IS_TRX_TABLE);
  g_assert_true(process(ANSI_COLUMNS ");\n", "rocksdb") & IS_TRX_TABLE);
  g_assert_false(process(ANSI_COLUMNS ");\n", "MyISAM") & IS_TRX_TABLE);
  g_assert_false(process(ANSI_COLUMNS ");\n", NULL) & IS_TRX_TABLE);
  // Indexes are still split out of an ANSI statement
  g_assert_true(process(COLUMNS ");\n", "InnoDB") & IS_ALTER_TABLE_PRESENT);

  // set_create_table_engine replaces ENGINE=, in any case
  check_engine(COLUMNS ") ENGINE=MyISAM DEFAULT CHARSET=utf8mb4;\n", "RocksDB", COLUMNS ") ENGINE=RocksDB DEFAULT CHARSET=utf8mb4;\n");
  check_engine(COLUMNS ") engine=MyISAM;\n", "InnoDB", COLUMNS ") ENGINE=InnoDB;\n");
  // adds it when it is missing
  check_engine(ANSI_COLUMNS ");\n", "InnoDB", ANSI_COLUMNS ") ENGINE=InnoDB;\n");
  check_engine(ANSI_COLUMNS ")\n", "InnoDB", ANSI_COLUMNS ") ENGINE=InnoDB\n");
  check_engine(ANSI_COLUMNS ") DEFAULT CHARSET=utf8mb4;\n", "InnoDB", ANSI_COLUMNS ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;\n");
  // does not touch SECONDARY_ENGINE or a column comment
  check_engine("CREATE TABLE `t` (\n  `a` int COMMENT 'ENGINE=MyISAM'\n) ENGINE=InnoDB SECONDARY_ENGINE=RAPID;\n", "RocksDB",
      "CREATE TABLE `t` (\n  `a` int COMMENT 'ENGINE=MyISAM'\n) ENGINE=RocksDB SECONDARY_ENGINE=RAPID;\n");
  // and sets it on every partition
  check_engine(COLUMNS ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4\n" PARTITIONS, "RocksDB",
      COLUMNS ") ENGINE=RocksDB DEFAULT CHARSET=utf8mb4\n/*!50100 PARTITION BY RANGE (`a`)\n(PARTITION p0 VALUES LESS THAN (10) ENGINE = RocksDB,\n PARTITION p1 VALUES LESS THAN MAXVALUE ENGINE = RocksDB) */;\n");
  check_engine(ANSI_COLUMNS ")\n" PARTITIONS, "RocksDB",
      ANSI_COLUMNS ") ENGINE=RocksDB\n/*!50100 PARTITION BY RANGE (`a`)\n(PARTITION p0 VALUES LESS THAN (10) ENGINE = RocksDB,\n PARTITION p1 VALUES LESS THAN MAXVALUE ENGINE = RocksDB) */;\n");
  return 0;
}
