DROP DATABASE IF EXISTS specific_64;
CREATE DATABASE specific_64;

USE specific_64;

-- --rows is larger than the table: the EXPLAIN estimate is below the chunk size (#2451)
CREATE TABLE `t_rows_above_estimate` (
  `id` int NOT NULL AUTO_INCREMENT,
  `val` int DEFAULT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB
/*!50100 PARTITION BY RANGE (`id`)
(PARTITION p0 VALUES LESS THAN (6) ENGINE = InnoDB,
 PARTITION p1 VALUES LESS THAN (11) ENGINE = InnoDB,
 PARTITION p2 VALUES LESS THAN (16) ENGINE = InnoDB,
 PARTITION p3 VALUES LESS THAN (21) ENGINE = InnoDB) */
;

INSERT INTO t_rows_above_estimate(val) values (1),(2),(3),(4),(5);
INSERT INTO t_rows_above_estimate(val) values (1),(2),(3),(4),(5);
INSERT INTO t_rows_above_estimate(val) values (1),(2),(3),(4),(5);
INSERT INTO t_rows_above_estimate(val) values (1),(2),(3),(4),(5);

ANALYZE TABLE t_rows_above_estimate;

-- Stale statistics: they are not recalculated after the inserts and there is
-- no ANALYZE TABLE, so the EXPLAIN estimate is ~1 although --rows is 4
CREATE TABLE `t_stale_stats` (
  `id` int NOT NULL AUTO_INCREMENT,
  `val` int DEFAULT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB STATS_PERSISTENT=1 STATS_AUTO_RECALC=0
/*!50100 PARTITION BY RANGE (`id`)
(PARTITION p0 VALUES LESS THAN (6) ENGINE = InnoDB,
 PARTITION p1 VALUES LESS THAN (11) ENGINE = InnoDB,
 PARTITION p2 VALUES LESS THAN (16) ENGINE = InnoDB,
 PARTITION p3 VALUES LESS THAN (21) ENGINE = InnoDB) */
;

INSERT INTO t_stale_stats(val) values (1),(2),(3),(4),(5);
INSERT INTO t_stale_stats(val) values (1),(2),(3),(4),(5);
INSERT INTO t_stale_stats(val) values (1),(2),(3),(4),(5);
INSERT INTO t_stale_stats(val) values (1),(2),(3),(4),(5);

-- Reload the persistent statistics, which were computed when the table was empty
FLUSH TABLES t_stale_stats;
