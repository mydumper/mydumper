DROP DATABASE IF EXISTS specific_60;
CREATE DATABASE specific_60;
CREATE TABLE specific_60.t (id INT PRIMARY KEY, v VARCHAR(10));
INSERT INTO specific_60.t VALUES (1, 'a'), (2, 'b'), (3, 'c');
