-- The database as it is after a restore with --skip-indexes --skip-constraints --skip-create-view --skip-triggers
DROP DATABASE IF EXISTS specific_63;
CREATE DATABASE specific_63;
USE specific_63;

CREATE TABLE parent (id int NOT NULL, PRIMARY KEY (id));
CREATE TABLE child (
  id int NOT NULL AUTO_INCREMENT,
  group_id int NOT NULL,
  parent_id int DEFAULT NULL,
  payload varchar(64) NOT NULL,
  PRIMARY KEY (id)
);

INSERT INTO parent VALUES (1), (2);
INSERT INTO child (id, group_id, parent_id, payload) VALUES
  (1, 10, 1, 'alpha'),
  (2, 10, 2, 'beta'),
  (3, 20, NULL, 'gamma'),
  (4, 30, 1, 'delta');
