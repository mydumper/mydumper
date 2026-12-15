/*
 * test_mysqldump_stream.c
 *
 * Drives the REAL process_mysqldump_stream() from src/myloader/myloader_mysqldump.c
 * (myloader --mysqldump --stream, issues #1859 and #1291) over hand-written
 * dumps, and checks the files it writes and the order it hands them to the
 * loader in. The dumps are the kinds that cannot be taken in the test
 * environment, next to the default one: MariaDB (the sandbox line, its own
 * executable comments, sequences), MySQL 5.x (placeholders of the views made with
 * CREATE TABLE), mysqlpump (qualified names, DELIMITER //, the indexes after
 * the data), a dump without header (--compact), a routine with ALTER DATABASE
 * around it, CRLF line ends, names that cannot be used in a filename, and the
 * data of two tables in turns.
 *
 * test/test_myloader_mysqldump_stream.sh restores real dumps on a server.
 *
 * No database and no server: it only needs stdin, a directory to write into,
 * and the handful of symbols stubbed below.
 *
 * Build/run:  ctest -R mysqldump_stream_split --output-on-failure
 */

#include <glib.h>
#include <glib/gstdio.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "myloader/myloader_mysqldump.h"

/* ── the globals and helpers process_mysqldump_stream() links against ───── */

gchar *directory = NULL;
gchar *target_db = NULL;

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

static GPtrArray *pushed;
void              process_filename_push(const gchar *filename)
{
  g_ptr_array_add(pushed, g_strdup(filename));
}

/* ── harness ──────────────────────────────────────────────────────────────── */

static int         failed = 0;
static const char *test_name = NULL;
static gboolean    test_failed;

static void fail(const char *fmt, ...)
{
  va_list ap;
  va_start(ap, fmt);
  fprintf(stderr, "  FAIL [%s] ", test_name);
  vfprintf(stderr, fmt, ap);
  fprintf(stderr, "\n");
  va_end(ap);
  failed++;
  test_failed = TRUE;
}

static gchar *read_file(const char *name)
{
  gchar *path = g_build_filename(directory, name, NULL);
  gchar *data = NULL;
  if (!g_file_get_contents(path, &data, NULL, NULL))
    data = NULL;
  g_free(path);
  return data;
}

static void start(const char *name, const char *dump, const char *target)
{
  test_name = name;
  test_failed = FALSE;
  directory = g_dir_make_tmp("md1859_XXXXXX", NULL);
  g_assert_nonnull(directory);
  gchar *in = g_build_filename(directory, "stdin.sql", NULL);
  g_assert_true(g_file_set_contents(in, dump, -1, NULL));
  pushed = g_ptr_array_new_with_free_func(g_free);
  target_db = (gchar *)target;
  FILE *f = fopen(in, "rb");
  g_assert_nonnull(f);
  process_mysqldump_stream(f);
  fclose(f);
  g_unlink(in);
  g_free(in);
}

static void finish(void)
{
  GDir        *d = g_dir_open(directory, 0, NULL);
  const gchar *name;
  while ((name = g_dir_read_name(d)))
  {
    gchar *path = g_build_filename(directory, name, NULL);
    g_unlink(path);
    g_free(path);
  }
  g_dir_close(d);
  g_rmdir(directory);
  g_free(directory);
  directory = NULL;
  g_ptr_array_free(pushed, TRUE);
  pushed = NULL;
  if (!test_failed)
    fprintf(stdout, "  ok   [%s]\n", test_name);
}

// The files handed to the loader, in this order, metadata.header first
static void expect_pushed(const char *const *names)
{
  guint i;
  for (i = 0; names[i]; i++)
    if (i + 1 >= pushed->len || strcmp(names[i], g_ptr_array_index(pushed, i + 1)))
    {
      fail("file %u pushed is %s, expected %s", i + 1,
          i + 1 < pushed->len ? (char *)g_ptr_array_index(pushed, i + 1) : "(none)", names[i]);
      break;
    }
  if (!names[i] && pushed->len != i + 1)
    fail("%u files pushed, expected %u", pushed->len - 1, i);
  if (!pushed->len || strcmp(g_ptr_array_index(pushed, 0), "metadata.header"))
    fail("metadata.header was not pushed first");
}

// The whole content of a file
static void expect_content(const char *name, const char *content)
{
  gchar *data = read_file(name);
  if (!data)
    fail("%s was not written", name);
  else if (strcmp(data, content))
    fail("%s is:\n%s\n--- expected:\n%s", name, data, content);
  g_free(data);
}

static void expect_contains(const char *name, const char *contains, const char *not_contains)
{
  gchar *data = read_file(name);
  if (!data)
  {
    fail("%s was not written", name);
    return;
  }
  if (contains && !strstr(data, contains))
    fail("%s does not contain:\n%s\n--- it is:\n%s", name, contains, data);
  if (not_contains && strstr(data, not_contains))
    fail("%s contains:\n%s\n--- it is:\n%s", name, not_contains, data);
  g_free(data);
}

/* ── MySQL 8.0 with its default options ───────────────────────────────────── */

#define MYSQL80_HEADER                                                                           \
  "-- MySQL dump 10.13  Distrib 8.0.46, for Linux (x86_64)\n"                                    \
  "--\n-- Host: localhost    Database: db1\n"                                                    \
  "-- ------------------------------------------------------\n-- Server version\t8.4.7\n\n"     \
  "/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */;\n"                          \
  "/*!50503 SET NAMES utf8mb4 */;\n"                                                             \
  "/*!40103 SET @OLD_TIME_ZONE=@@TIME_ZONE */;\n"                                                \
  "/*!40103 SET TIME_ZONE='+00:00' */;\n"                                                        \
  "/*!40014 SET @OLD_UNIQUE_CHECKS=@@UNIQUE_CHECKS, UNIQUE_CHECKS=0 */;\n"                       \
  "/*!40014 SET @OLD_FOREIGN_KEY_CHECKS=@@FOREIGN_KEY_CHECKS, FOREIGN_KEY_CHECKS=0 */;\n"        \
  "/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */;\n"                \
  "/*!40111 SET @OLD_SQL_NOTES=@@SQL_NOTES, SQL_NOTES=0 */;\n"                                   \
  "/*!50717 SELECT COUNT(*) INTO @rocksdb_has_p_s_session_variables FROM INFORMATION_SCHEMA.TABLES */;\n" \
  "/*!50717 PREPARE s FROM @rocksdb_get_is_supported */;\n"                                      \
  "SET @MYSQLDUMP_TEMP_LOG_BIN = @@SESSION.SQL_LOG_BIN;\n"                                       \
  "SET @@SESSION.SQL_LOG_BIN= 0;\n"                                                              \
  "\n--\n-- GTID state at the beginning of the backup\n--\n\n"                                   \
  "SET @@GLOBAL.GTID_PURGED=/*!80000 '+'*/ 'uuid:1-5';\n"

#define MYSQL80_FOOTER                                                       \
  "SET @@SESSION.SQL_LOG_BIN = @MYSQLDUMP_TEMP_LOG_BIN;\n"                   \
  "/*!50112 SET @disable_bulk_load = IF (@is_rocksdb_supported, 'a', 'b') */;\n" \
  "/*!50112 PREPARE s FROM @disable_bulk_load */;\n"                         \
  "/*!40103 SET TIME_ZONE=@OLD_TIME_ZONE */;\n"                              \
  "/*!40101 SET SQL_MODE=@OLD_SQL_MODE */;\n"                                \
  "/*!40014 SET FOREIGN_KEY_CHECKS=@OLD_FOREIGN_KEY_CHECKS */;\n"            \
  "/*!40014 SET UNIQUE_CHECKS=@OLD_UNIQUE_CHECKS */;\n"                      \
  "/*!40101 SET CHARACTER_SET_CLIENT=@OLD_CHARACTER_SET_CLIENT */;\n"        \
  "/*!40111 SET SQL_NOTES=@OLD_SQL_NOTES */;\n"                              \
  "\n-- Dump completed on 2026-01-01  0:00:00\n"

// The session settings of the header, at the top of every file
#define MYSQL80_FILE_HEADER                     \
  "/*!50503 SET NAMES utf8mb4 */;\n"            \
  "/*!40103 SET TIME_ZONE='+00:00' */;\n"       \
  "/*!40014 SET UNIQUE_CHECKS=0 */;\n"          \
  "/*!40014 SET FOREIGN_KEY_CHECKS=0 */;\n"     \
  "/*!40101 SET SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */;\n" \
  "/*!40111 SET SQL_NOTES=0 */;\n"

// and of the table definitions, which myloader parses
#define MYSQL80_TABLE_HEADER                    \
  "/*!40101 SET NAMES utf8mb4 */;\n"            \
  "/*!40101 SET TIME_ZONE='+00:00' */;\n"       \
  "/*!40101 SET UNIQUE_CHECKS=0 */;\n"          \
  "/*!40101 SET FOREIGN_KEY_CHECKS=0 */;\n"     \
  "/*!40101 SET SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */;\n" \
  "/*!40101 SET SQL_NOTES=0 */;\n"

#define TRIGGER_CONTEXT                                                       \
  "/*!50003 SET @saved_cs_client      = @@character_set_client */ ;\n"        \
  "/*!50003 SET character_set_client  = latin1 */ ;\n"                        \
  "/*!50003 SET @saved_sql_mode       = @@sql_mode */ ;\n"                    \
  "/*!50003 SET sql_mode              = 'STRICT_TRANS_TABLES' */ ;\n"
#define TRIGGER_RESTORE                                                       \
  "/*!50003 SET sql_mode              = @saved_sql_mode */ ;\n"               \
  "/*!50003 SET character_set_client  = @saved_cs_client */ ;\n"
// as they are written: the blanks before the delimiter are left out
#define TRIGGER_CONTEXT_OUT                                                   \
  "/*!50003 SET @saved_cs_client      = @@character_set_client */;\n"        \
  "/*!50003 SET character_set_client  = latin1 */;\n"                        \
  "/*!50003 SET @saved_sql_mode       = @@sql_mode */;\n"                    \
  "/*!50003 SET sql_mode              = 'STRICT_TRANS_TABLES' */;\n"
#define TRIGGER_RESTORE_OUT                                                   \
  "/*!50003 SET sql_mode              = @saved_sql_mode */;\n"               \
  "/*!50003 SET character_set_client  = @saved_cs_client */;\n"

static void test_mysql80(void)
{
  start("mysql 8.0 default options",
      MYSQL80_HEADER
      "\n--\n-- Current Database: `db1`\n--\n\n"
      "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `db1` /*!40100 DEFAULT CHARACTER SET latin1 */;\n"
      "\nUSE `db1`;\n"
      "\n--\n-- Table structure for table `t`\n--\n\n"
      "DROP TABLE IF EXISTS `t`;\n"
      "/*!40101 SET @saved_cs_client     = @@character_set_client */;\n"
      "/*!50503 SET character_set_client = utf8mb4 */;\n"
      "CREATE TABLE `t` (\n  `id` int NOT NULL,\n  `c` text COMMENT 'a;\\n'\n) ENGINE=InnoDB;\n"
      "/*!40101 SET character_set_client = @saved_cs_client */;\n"
      "\n--\n-- Dumping data for table `t`\n--\n\n"
      "LOCK TABLES `t` WRITE;\n"
      "/*!40000 ALTER TABLE `t` DISABLE KEYS */;\n"
      "INSERT INTO `t` VALUES (1,'x;\\n-- not a comment\\n'),(2,'it''s; DELIMITER //');\n"
      "/*!40000 ALTER TABLE `t` ENABLE KEYS */;\n"
      "UNLOCK TABLES;\n"
      TRIGGER_CONTEXT
      "DELIMITER ;;\n"
      "/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`%`*/ /*!50003 TRIGGER `trg1` BEFORE INSERT ON `t` FOR EACH ROW SET NEW.id = NEW.id */;;\n"
      "DELIMITER ;\n"
      TRIGGER_RESTORE
      TRIGGER_CONTEXT
      "DELIMITER ;;\n"
      "/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`%`*/ /*!50003 TRIGGER `trg2` AFTER INSERT ON `t` FOR EACH ROW BEGIN\n"
      "\n"
      "  -- a comment; with a ;\n"
      "  SET @a = ';;';\n"
      "END */;;\n"
      "DELIMITER ;\n"
      TRIGGER_RESTORE
      "\n--\n-- Temporary view structure for view `v`\n--\n\n"
      "DROP TABLE IF EXISTS `v`;\n"
      "/*!50001 DROP VIEW IF EXISTS `v`*/;\n"
      "SET @saved_cs_client     = @@character_set_client;\n"
      "/*!50503 SET character_set_client = utf8mb4 */;\n"
      "/*!50001 CREATE VIEW `v` AS SELECT \n 1 AS `id`,\n 1 AS `a``b`*/;\n"
      "SET character_set_client = @saved_cs_client;\n"
      "\n--\n-- Dumping events for database 'db1'\n--\n\n"
      "/*!50106 SET @save_time_zone= @@TIME_ZONE */ ;\n"
      "/*!50106 DROP EVENT IF EXISTS `ev1` */;\n"
      "DELIMITER ;;\n"
      "/*!50003 SET @saved_time_zone      = @@time_zone */ ;;\n"
      "/*!50003 SET time_zone             = 'SYSTEM' */ ;;\n"
      "/*!50106 CREATE*/ /*!50117 DEFINER=`root`@`%`*/ /*!50106 EVENT `ev1` ON SCHEDULE EVERY 1 DAY DISABLE DO DELETE FROM t */ ;;\n"
      "/*!50003 SET time_zone             = @saved_time_zone */ ;;\n"
      "DELIMITER ;\n"
      "/*!50106 SET TIME_ZONE= @save_time_zone */ ;\n"
      "\n--\n-- Dumping routines for database 'db1'\n--\n\n"
      "/*!50003 DROP PROCEDURE IF EXISTS `p1` */;\n"
      TRIGGER_CONTEXT
      "DELIMITER ;;\n"
      "CREATE DEFINER=`root`@`%` PROCEDURE `p1`()\n"
      "BEGIN\n"
      "  SELECT 1;\n"
      "END ;;\n"
      "DELIMITER ;\n"
      TRIGGER_RESTORE
      "\n--\n-- Current Database: `db1`\n--\n\n"
      "USE `db1`;\n"
      "\n--\n-- Final view structure for view `v`\n--\n\n"
      "/*!50001 DROP VIEW IF EXISTS `v`*/;\n"
      "/*!50001 SET @saved_cs_client          = @@character_set_client */;\n"
      "/*!50001 SET character_set_client      = latin1 */;\n"
      "/*!50001 CREATE ALGORITHM=UNDEFINED */\n"
      "/*!50013 DEFINER=`root`@`%` SQL SECURITY DEFINER */\n"
      "/*!50001 VIEW `v` AS select `t`.`id` AS `id`,1 AS `a``b` from `t` */;\n"
      "/*!50001 SET character_set_client      = @saved_cs_client */;\n"
      MYSQL80_FOOTER,
      NULL);
  const char *order[] = {"db1-schema-create.sql", "db1.t-schema.sql", "db1.t.00000.sql", "db1.v-schema.sql",
      "db1.v-schema-view.sql", "db1.t-schema-triggers.sql", "db1-schema-events.sql", "db1-schema-routines.sql", NULL};
  expect_pushed(order);
  expect_content("db1-schema-create.sql", MYSQL80_FILE_HEADER
      "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `db1` /*!40100 DEFAULT CHARACTER SET latin1 */;\n");
  expect_content("db1.t-schema.sql", MYSQL80_TABLE_HEADER
      "CREATE TABLE `t` (\n  `id` int NOT NULL,\n  `c` text COMMENT 'a;\\n'\n) ENGINE=InnoDB;\n");
  expect_content("db1.t.00000.sql", MYSQL80_FILE_HEADER
      "INSERT INTO `t` VALUES (1,'x;\\n-- not a comment\\n'),(2,'it''s; DELIMITER //');\n");
  // the trigger with ; at the end of its lines needs a delimiter
  expect_content("db1.t-schema-triggers.sql", MYSQL80_FILE_HEADER
      TRIGGER_CONTEXT_OUT
      "DROP TRIGGER IF EXISTS `trg1`;\n"
      "/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`%`*/ /*!50003 TRIGGER `trg1` BEFORE INSERT ON `t` FOR EACH ROW SET NEW.id = NEW.id */;\n"
      TRIGGER_RESTORE_OUT
      TRIGGER_CONTEXT_OUT
      "DROP TRIGGER IF EXISTS `trg2`;\n"
      "DELIMITER ;;\n"
      "/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`%`*/ /*!50003 TRIGGER `trg2` AFTER INSERT ON `t` FOR EACH ROW BEGIN\n"
      "\n"
      "  -- a comment; with a ;\n"
      "  SET @a = ';;';\n"
      "END */;;\n"
      "DELIMITER ;\n"
      TRIGGER_RESTORE_OUT);
  expect_content("db1.v-schema.sql", MYSQL80_TABLE_HEADER
      "CREATE TABLE IF NOT EXISTS `v`(\n`id` int,\n`a``b` int\n) ENGINE=MEMORY;\n");
  expect_content("db1.v-schema-view.sql", MYSQL80_FILE_HEADER
      "DROP TABLE IF EXISTS `v`;\n"
      "DROP VIEW IF EXISTS `v`;\n"
      "/*!50001 SET @saved_cs_client          = @@character_set_client */;\n"
      "/*!50001 SET character_set_client      = latin1 */;\n"
      "/*!50001 CREATE ALGORITHM=UNDEFINED */\n"
      "/*!50013 DEFINER=`root`@`%` SQL SECURITY DEFINER */\n"
      "/*!50001 VIEW `v` AS select `t`.`id` AS `id`,1 AS `a``b` from `t` */;\n"
      "/*!50001 SET character_set_client      = @saved_cs_client */;\n");
  expect_content("db1-schema-events.sql", MYSQL80_FILE_HEADER
      "/*!50106 SET @save_time_zone= @@TIME_ZONE */;\n"
      "/*!50003 SET @saved_time_zone      = @@time_zone */;\n"
      "/*!50003 SET time_zone             = 'SYSTEM' */;\n"
      "DROP EVENT IF EXISTS `ev1`;\n"
      "/*!50106 CREATE*/ /*!50117 DEFINER=`root`@`%`*/ /*!50106 EVENT `ev1` ON SCHEDULE EVERY 1 DAY DISABLE DO DELETE FROM t */;\n"
      "/*!50003 SET time_zone             = @saved_time_zone */;\n"
      "/*!50106 SET TIME_ZONE= @save_time_zone */;\n");
  expect_content("db1-schema-routines.sql", MYSQL80_FILE_HEADER
      TRIGGER_CONTEXT_OUT
      "DROP PROCEDURE IF EXISTS `p1`;\n"
      "DELIMITER ;;\n"
      "CREATE DEFINER=`root`@`%` PROCEDURE `p1`()\n"
      "BEGIN\n"
      "  SELECT 1;\n"
      "END;;\n"
      "DELIMITER ;\n"
      TRIGGER_RESTORE_OUT);
  finish();
}

/* ── without header: --compact, one database, CRLF ───────────────────────── */

static void test_compact(void)
{
  start("compact, one database, -B, CRLF",
      "/*!40101 SET @saved_cs_client     = @@character_set_client */;\r\n"
      "/*!50503 SET character_set_client = utf8mb4 */;\r\n"
      "CREATE TABLE `t` (\r\n  `id` int NOT NULL\r\n) ENGINE=InnoDB;\r\n"
      "/*!40101 SET character_set_client = @saved_cs_client */;\r\n"
      "INSERT INTO `t` VALUES (1);\r\n"
      "INSERT INTO `t` VALUES (2);",
      "dst");
  const char *order[] = {"dst-schema-create.sql", "dst.t-schema.sql", "dst.t.00000.sql", NULL};
  expect_pushed(order);
  expect_content("dst.t-schema.sql",
      "/*!40101 SET NAMES utf8mb4 */;\n/*!40101 SET TIME_ZONE='+00:00' */;\n"
      "CREATE TABLE `t` (\r\n  `id` int NOT NULL\r\n) ENGINE=InnoDB;\n");
  expect_content("dst.t.00000.sql",
      "/*!40101 SET NAMES utf8mb4 */;\n/*!40103 SET TIME_ZONE='+00:00' */;\n"
      "INSERT INTO `t` VALUES (1);\nINSERT INTO `t` VALUES (2);\n");
  finish();
}

/* ── MariaDB ──────────────────────────────────────────────────────────────── */

static void test_mariadb(void)
{
  start("mariadb-dump: sandbox, /*M!, sequence, history, view as CREATE TABLE",
      "/*M!999999\\- enable the sandbox mode */ \n"
      "-- MariaDB dump 10.19-11.4.9-MariaDB, for debian-linux-gnu (x86_64)\n"
      "--\n-- Host: localhost    Database: db1\n"
      "-- ------------------------------------------------------\n\n"
      "/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */;\n"
      "/*!40101 SET NAMES utf8mb4 */;\n"
      "/*!40103 SET @OLD_TIME_ZONE=@@TIME_ZONE */;\n"
      "/*!40103 SET TIME_ZONE='+00:00' */;\n"
      "/*M!100616 SET @OLD_NOTE_VERBOSITY=@@NOTE_VERBOSITY, NOTE_VERBOSITY=0 */;\n"
      "\n--\n-- Current Database: `db1`\n--\n\n"
      "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `db1` /*!40100 DEFAULT CHARACTER SET latin1 COLLATE latin1_swedish_ci */;\n"
      "\nUSE `db1`;\n"
      "\n--\n-- Sequence structure for `s1`\n--\n\n"
      "DROP SEQUENCE IF EXISTS `s1`;\n"
      "CREATE SEQUENCE `s1` start with 10 minvalue 1 maxvalue 9223372036854775806 increment by 5 cache 1000 nocycle ENGINE=InnoDB;\n"
      "SELECT SETVAL(`s1`, 1010, 0);\n"
      "\n--\n-- Table structure for table `t`\n--\n\n"
      "DROP TABLE IF EXISTS `t`;\n"
      "/*!40101 SET @saved_cs_client     = @@character_set_client */;\n"
      "/*!40101 SET character_set_client = utf8 */;\n"
      "CREATE TABLE `t` (\n  `id` int(11) NOT NULL DEFAULT nextval(`db1`.`s1`)\n) ENGINE=InnoDB;\n"
      "/*!40101 SET character_set_client = @saved_cs_client */;\n"
      "\n--\n-- Dumping data for table `t`\n--\n\n"
      "/*M!101100 SET @old_system_versioning_insert_history=@@session.system_versioning_insert_history, @@session.system_versioning_insert_history=1 */;\n"
      "LOCK TABLES `t` WRITE;\n"
      "/*!40000 ALTER TABLE `t` DISABLE KEYS */;\n"
      "INSERT INTO `t` VALUES\n(1),\n(2);\n"
      "/*!40000 ALTER TABLE `t` ENABLE KEYS */;\n"
      "UNLOCK TABLES;\n"
      "/*M!101100 SET system_versioning_insert_history=@old_system_versioning_insert_history */;\n"
      "DELIMITER ;;\n"
      "/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`%`*/ /*!50003 TRIGGER tr1 BEFORE INSERT ON t FOR EACH ROW SET NEW.id=NEW.id */;;\n"
      "DELIMITER ;\n"
      "\n--\n-- Temporary table structure for view `v`\n--\n\n"
      "DROP TABLE IF EXISTS `v`;\n"
      "/*!50001 DROP VIEW IF EXISTS `v`*/;\n"
      "/*!50001 CREATE TABLE `v` (\n  `id` tinyint NOT NULL,\n  `x``y` tinyint NOT NULL\n) ENGINE=MyISAM */;\n"
      "\n--\n-- Final view structure for view `v`\n--\n\n"
      "/*!50001 DROP TABLE IF EXISTS `v`*/;\n"
      "/*!50001 DROP VIEW IF EXISTS `v`*/;\n"
      "/*!50001 CREATE ALGORITHM=UNDEFINED */\n"
      "/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */\n"
      "/*!50001 VIEW `v` AS select `t`.`id` AS `id`,1 AS `x``y` from `t` */;\n"
      "/*!40103 SET TIME_ZONE=@OLD_TIME_ZONE */;\n"
      "/*M!100616 SET NOTE_VERBOSITY=@OLD_NOTE_VERBOSITY */;\n"
      "\n-- Dump completed on 2026-01-01  0:00:00\n",
      NULL);
  const char *order[] = {"db1-schema-create.sql", "db1.s1-schema-sequence.sql", "db1.t-schema.sql", "db1.t.00000.sql",
      "db1.v-schema.sql", "db1.v-schema-view.sql", "db1.t-schema-triggers.sql", NULL};
  expect_pushed(order);
#define MARIADB_FILE_HEADER "/*!40101 SET NAMES utf8mb4 */;\n/*!40103 SET TIME_ZONE='+00:00' */;\n/*M!100616 SET NOTE_VERBOSITY=0 */;\n"
  expect_content("db1.s1-schema-sequence.sql", MARIADB_FILE_HEADER
      "DROP TABLE IF EXISTS `s1`;\n"
      "CREATE SEQUENCE `s1` start with 10 minvalue 1 maxvalue 9223372036854775806 increment by 5 cache 1000 nocycle ENGINE=InnoDB;\n"
      "DO SETVAL(`s1`, 1010, 0);\n");
  // the MariaDB settings are left out of the table definitions
  expect_content("db1.t-schema.sql",
      "/*!40101 SET NAMES utf8mb4 */;\n/*!40101 SET TIME_ZONE='+00:00' */;\n"
      "CREATE TABLE `t` (\n  `id` int(11) NOT NULL DEFAULT nextval(`db1`.`s1`)\n) ENGINE=InnoDB;\n");
  // mariadb-dump --dump-history: the data is inserted with its history
  expect_content("db1.t.00000.sql", MARIADB_FILE_HEADER
      "/*M!101100 SET @@session.system_versioning_insert_history=1 */;\n"
      "INSERT INTO `t` VALUES\n(1),\n(2);\n");
  // the names that are not quoted are
  expect_contains("db1.t-schema-triggers.sql",
      "DROP TRIGGER IF EXISTS `tr1`;\n/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`%`*/ /*!50003 TRIGGER `tr1` BEFORE INSERT ON `t` FOR EACH ROW SET NEW.id=NEW.id */;\n",
      "@old_");
  expect_contains("db1.v-schema.sql", "CREATE TABLE IF NOT EXISTS `v`(\n`id` int,\n`x``y` int\n) ENGINE=MEMORY;\n", NULL);
  expect_contains("db1.v-schema-view.sql", "DROP TABLE IF EXISTS `v`;\nDROP VIEW IF EXISTS `v`;\n/*!50001 CREATE ALGORITHM", "@OLD_");
  finish();
}

/* ── mysqlpump ────────────────────────────────────────────────────────────── */

static void test_mysqlpump(void)
{
  start("mysqlpump: qualified names, DELIMITER //, indexes after the data",
      "-- Dump created by MySQL pump utility, version: 8.0.46, Linux (x86_64)\n"
      "SET @OLD_SQL_MODE=@@SQL_MODE;\n"
      "SET SQL_MODE=\"NO_AUTO_VALUE_ON_ZERO\";\n"
      "SET @@SESSION.SQL_LOG_BIN= 0;\n"
      "SET NAMES utf8mb4;\n"
      "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `db1` /*!40100 DEFAULT CHARACTER SET latin1 */;\n"
      "DROP VIEW IF EXISTS `db1`.`v`;\n"
      "CREATE VIEW `db1`.`v` AS SELECT\n 1 AS `id`;\n"
      "CREATE TABLE `db1`.`t` (\n`id` int NOT NULL,\nPRIMARY KEY (`id`)\n) ENGINE=InnoDB\n;\n"
      "DELIMITER //\n"
      "CREATE DEFINER=`root`@`%` PROCEDURE `db1`.`p`()\nBEGIN\n  SELECT 1;\nEND//\n"
      "DELIMITER ;\n"
      ";\n"
      "INSERT INTO `db1`.`t` VALUES (1),(2);\n"
      "DELIMITER //\n"
      "/*!50017 CREATE*/ /*!50003 DEFINER=`root`@`%`*/ /*!50017 TRIGGER `db1`.`trg` BEFORE INSERT ON `t` FOR EACH ROW SET NEW.id = NEW.id */\n"
      "//\n"
      "DELIMITER ;\n"
      ";\n"
      "DROP VIEW IF EXISTS `db1`.`v`;\n"
      "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `db1`.`v` AS select `db1`.`t`.`id` AS `id` from `db1`.`t`;\n"
      "USE `db1`;\n"
      "ALTER TABLE `db1`.`t` ADD KEY `k` (`id`);\n"
      "SET SQL_MODE=@OLD_SQL_MODE;\n",
      NULL);
  const char *order[] = {"db1-schema-create.sql", "db1.v-schema.sql", "db1.t-schema.sql", "db1.t.00000.sql",
      "db1.v-schema-view.sql", "db1-schema-routines.sql", "db1.t-schema-triggers.sql", NULL};
  expect_pushed(order);
  expect_content("db1.t-schema.sql",
      "/*!40101 SET SQL_MODE=\"NO_AUTO_VALUE_ON_ZERO\" */;\n/*!40101 SET NAMES utf8mb4 */;\n"
      "CREATE TABLE `t` (\n`id` int NOT NULL,\nPRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n");
  expect_content("db1.t.00000.sql",
      "SET SQL_MODE=\"NO_AUTO_VALUE_ON_ZERO\";\nSET NAMES utf8mb4;\nINSERT INTO `t` VALUES (1),(2);\n");
  expect_contains("db1.v-schema.sql", "CREATE TABLE IF NOT EXISTS `v`(\n`id` int\n) ENGINE=MEMORY;\n", NULL);
  expect_contains("db1.v-schema-view.sql", "SQL SECURITY DEFINER VIEW `v` AS select `db1`.`t`.`id`", NULL);
  expect_contains("db1-schema-routines.sql",
      "DROP PROCEDURE IF EXISTS `p`;\nDELIMITER ;;\nCREATE DEFINER=`root`@`%` PROCEDURE `p`()\nBEGIN\n  SELECT 1;\nEND;;\nDELIMITER ;\n", NULL);
  expect_contains("db1.t-schema-triggers.sql",
      "DROP TRIGGER IF EXISTS `trg`;\n/*!50017 CREATE*/ /*!50003 DEFINER=`root`@`%`*/ /*!50017 TRIGGER `trg` BEFORE INSERT ON `t` FOR EACH ROW SET NEW.id = NEW.id */;\n"
      "ALTER TABLE `t` ADD KEY `k` (`id`);\n",
      NULL);
  finish();
}

/* ── a routine created in another collation of its database ─────────────── */

static void test_alter_database(void)
{
  start("ALTER DATABASE around a routine, --skip-quote-names, names for files",
      "/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='' */;\n"
      "CREATE DATABASE `my.db`;\n"
      "USE `my.db`;\n"
      "CREATE TABLE a.b (id int);\n"
      "CREATE TABLE `odd/name` (id int);\n"
      "INSERT INTO `odd/name` VALUES (1);\n"
      "INSERT INTO t1 VALUES (1);\n"
      "INSERT INTO `odd/name` VALUES (2);\n"
      "ALTER DATABASE `my.db` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin ;\n"
      "/*!50003 SET @saved_sql_mode       = @@sql_mode */ ;\n"
      "/*!50003 SET sql_mode              = '' */ ;\n"
      "DELIMITER ;;\n"
      "CREATE FUNCTION f() RETURNS int\nRETURN 1 ;;\n"
      "DELIMITER ;\n"
      "/*!50003 SET sql_mode              = @saved_sql_mode */ ;\n"
      "ALTER DATABASE `my.db` CHARACTER SET latin1 COLLATE latin1_swedish_ci ;\n",
      NULL);
  const char *order[] = {"mydumper_mysqldump_0-schema-create.sql", "a-schema-create.sql", "a.b-schema.sql",
      "mydumper_mysqldump_0.mydumper_mysqldump_1-schema.sql", "mydumper_mysqldump_0.mydumper_mysqldump_1.00000.sql",
      "mydumper_mysqldump_0.t1.00000.sql", "mydumper_mysqldump_0-schema-routines.sql", NULL};
  expect_pushed(order);
  expect_contains("mydumper_mysqldump_0-schema-create.sql", "CREATE DATABASE `my.db`;\n", NULL);
  expect_contains("a.b-schema.sql", "CREATE TABLE `b` (id int);\n", NULL);
  // the data of two tables in turns goes to a file per table
  expect_contains("mydumper_mysqldump_0.mydumper_mysqldump_1.00000.sql",
      "INSERT INTO `odd/name` VALUES (1);\nINSERT INTO `odd/name` VALUES (2);\n", NULL);
  expect_contains("mydumper_mysqldump_0.t1.00000.sql", "INSERT INTO `t1` VALUES (1);\n", NULL);
  expect_content("mydumper_mysqldump_0-schema-routines.sql",
      "/*!40101 SET SQL_MODE='' */;\n/*!40101 SET NAMES utf8mb4 */;\n"
      "ALTER DATABASE  CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;\n"
      "/*!50003 SET @saved_sql_mode       = @@sql_mode */;\n"
      "/*!50003 SET sql_mode              = '' */;\n"
      "DROP FUNCTION IF EXISTS `f`;\n"
      "CREATE FUNCTION `f`() RETURNS int\nRETURN 1;\n"
      "/*!50003 SET sql_mode              = @saved_sql_mode */;\n"
      "ALTER DATABASE  CHARACTER SET latin1 COLLATE latin1_swedish_ci;\n");
  finish();
}

int main(void)
{
  fprintf(stdout, "=== test_mysqldump_stream ===\n");
  test_mysql80();
  test_compact();
  test_mariadb();
  test_mysqlpump();
  test_alter_database();
  fprintf(stdout, "\n");
  if (failed)
  {
    fprintf(stderr, "RESULT: %d check(s) FAILED\n", failed);
    return 1;
  }
  fprintf(stdout, "RESULT: all passed\n");
  return 0;
}
