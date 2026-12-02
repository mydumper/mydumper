-- Review of PR #2419: LOAD DATA with MariaDB UUID and INET4 columns, under
-- CHARACTER SET binary and --hex-blob.
--   var_names:   the BLOB column is named like the variable of the UUID column.
--   `odd``names`: column names with a backtick.
--   on_insert:   columns_on_insert (mydumper.cnf) on an INET4 column.
DROP DATABASE IF EXISTS specific_56;
CREATE DATABASE specific_56;

USE specific_56;

SET @version = SUBSTRING_INDEX(VERSION(), '-', 1);
SET @major = SUBSTRING_INDEX(@version, '.', 1) + 0;
SET @minor = SUBSTRING_INDEX(SUBSTRING_INDEX(@version, '.', 2), '.', -1) + 0;
SET @maria = VERSION() LIKE '%MariaDB%';
SET @uuid_type = IF(@maria AND (@major > 10 OR (@major = 10 AND @minor >= 7)), 'UUID', 'CHAR(36)');
SET @inet4_type = IF(@maria AND (@major > 10 OR (@major = 10 AND @minor >= 10)), 'INET4', 'VARCHAR(15)');

SET @create_table = CONCAT('CREATE TABLE var_names (id ', @uuid_type, ' NOT NULL PRIMARY KEY, mydumper_col_0 BLOB, mydumper_native_0 BLOB)');
PREPARE stmt FROM @create_table;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
INSERT INTO var_names VALUES
  ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', 0x0041FF, 0xFF4100),
  ('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', NULL, 0x00);

SET @create_table = CONCAT('CREATE TABLE `odd``names` (id INT NOT NULL PRIMARY KEY, `net``addr` ', @inet4_type, ', `pay``load` BLOB, `plain``text` VARCHAR(20))');
PREPARE stmt FROM @create_table;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
INSERT INTO `odd``names` VALUES (1, '192.0.2.1', 0x0041FF, 'a`b'), (2, NULL, NULL, NULL);

SET @create_table = CONCAT('CREATE TABLE on_insert (id INT NOT NULL PRIMARY KEY, ip ', @inet4_type, ' NOT NULL)');
PREPARE stmt FROM @create_table;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
INSERT INTO on_insert VALUES (1, '192.0.2.1'), (2, '198.51.100.7');
