#include <glib.h>

#include "myloader/myloader_clickhouse.h"

static guint cases;

static void check(const gchar *sql, const gchar *expected)
{
  gchar *result = clickhouse_create_table(sql, '`');
  g_assert_cmpstr(result, ==, expected);
  g_free(result);
  cases++;
}

static void check_type(const gchar *mysql, gboolean is_unsigned, const gchar *expected)
{
  gchar *result = clickhouse_column_type(mysql, is_unsigned);
  g_assert_cmpstr(result, ==, expected);
  g_free(result);
  cases++;
}

int main(void)
{
  check_type("tinyint(1)", FALSE, "Int8");
  check_type("int", TRUE, "UInt32");
  check_type("bigint(20)", TRUE, "UInt64");
  check_type("mediumint", FALSE, "Int32");
  check_type("decimal(10,2)", FALSE, "Decimal(10,2)");
  check_type("decimal", FALSE, "Decimal(10,0)");
  check_type("double", FALSE, "Float64");
  check_type("float(7,4)", FALSE, "Float32");
  check_type("datetime(6)", FALSE, "DateTime64(6)");
  check_type("timestamp", FALSE, "DateTime64(0)");
  check_type("date", FALSE, "Date32");
  check_type("year", FALSE, "UInt16");
  check_type("varchar(100)", FALSE, "String");
  check_type("enum('a','b,c')", FALSE, "String");
  check_type("json", FALSE, "String");
  check_type("time(3)", FALSE, "String");

  // MySQL 8 SHOW CREATE TABLE
  check("CREATE TABLE `t` (\n"
        "  `id` int NOT NULL AUTO_INCREMENT,\n"
        "  `u` bigint unsigned NOT NULL DEFAULT '0',\n"
        "  `s` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL COMMENT 'not null, really',\n"
        "  `e` enum('a','b,c','NOT NULL') NOT NULL DEFAULT 'a',\n"
        "  `d` datetime(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),\n"
        "  `g` int GENERATED ALWAYS AS ((`id` + 1)) VIRTUAL,\n"
        "  `we``ird` text,\n"
        "  PRIMARY KEY (`id`,`u`),\n"
        "  UNIQUE KEY `s` (`s`(10)),\n"
        "  KEY `d` (`d`),\n"
        "  CONSTRAINT `c` CHECK ((`id` > 0))\n"
        ") ENGINE=InnoDB AUTO_INCREMENT=4 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;\n",
      "CREATE TABLE `t` (\n"
      "  `id` Int32,\n"
      "  `u` UInt64,\n"
      "  `s` Nullable(String),\n"
      "  `e` String,\n"
      "  `d` Nullable(DateTime64(3)),\n"
      "  `we``ird` Nullable(String)\n"
      ") ENGINE = MergeTree ORDER BY (`id`,`u`);\n");
  // No primary key, IF NOT EXISTS (--append-if-not-exist), prefix length
  check("CREATE TABLE IF NOT EXISTS `t2` (\n"
        "  `a` int(11) DEFAULT NULL,\n"
        "  `b` blob NOT NULL\n"
        ") ENGINE=MyISAM DEFAULT CHARSET=latin1;\n",
      "CREATE TABLE IF NOT EXISTS `t2` (\n"
      "  `a` Nullable(Int32),\n"
      "  `b` String\n"
      ") ENGINE = MergeTree ORDER BY tuple();\n");
  check("CREATE TABLE `t3` (\n"
        "  `b` varchar(200) NOT NULL,\n"
        "  PRIMARY KEY (`b`(20))\n"
        ");\n",
      "CREATE TABLE `t3` (\n"
      "  `b` String\n"
      ") ENGINE = MergeTree ORDER BY (`b`);\n");
  // Not a CREATE TABLE
  check("CREATE VIEW `v` AS SELECT 1;\n", NULL);
  check("/*!40101 SET NAMES binary*/;\n", NULL);

  g_print("%u cases passed\n", cases);
  return 0;
}
