DROP DATABASE IF EXISTS specific_63;
CREATE DATABASE specific_63;
USE specific_63;

CREATE TABLE parent (id int NOT NULL, PRIMARY KEY (id));
CREATE TABLE child (
  id int NOT NULL AUTO_INCREMENT,
  group_id int NOT NULL,
  parent_id int DEFAULT NULL,
  payload varchar(64) NOT NULL,
  PRIMARY KEY (id),
  KEY idx_group_id (group_id),
  KEY idx_parent_id (parent_id),
  CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES parent (id)
);

INSERT INTO parent VALUES (1), (2);
INSERT INTO child (group_id, parent_id, payload) VALUES
  (10, 1, 'alpha'),
  (10, 2, 'beta'),
  (20, NULL, 'gamma'),
  (30, 1, 'delta');

CREATE VIEW child_view AS SELECT id, payload FROM child;
CREATE TRIGGER child_bi BEFORE INSERT ON child FOR EACH ROW SET NEW.payload = NEW.payload;
