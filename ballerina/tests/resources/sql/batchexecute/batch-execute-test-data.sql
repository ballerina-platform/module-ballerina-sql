CREATE TABLE IF NOT EXISTS DataTable(
  id INT IDENTITY,
  int_type     INTEGER UNIQUE,
  long_type    BIGINT,
  float_type   FLOAT,
  PRIMARY KEY (id)
);

INSERT INTO DataTable (int_type, long_type, float_type)
  VALUES(1, 9223372036854774807, 123.34);

INSERT INTO DataTable (int_type, long_type, float_type)
  VALUES(2, 9372036854774807, 124.34);

CREATE TABLE IF NOT EXISTS ChunkTable(
  id INT IDENTITY,
  int_type     INTEGER,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS KeySourceTable(
  grp          INTEGER,
  int_type     INTEGER
);

INSERT INTO KeySourceTable (grp, int_type) VALUES(1, 10);
INSERT INTO KeySourceTable (grp, int_type) VALUES(2, 20);
INSERT INTO KeySourceTable (grp, int_type) VALUES(2, 21);

CREATE TABLE IF NOT EXISTS KeyTable(
  id INT IDENTITY,
  int_type     INTEGER,
  PRIMARY KEY (id)
);
