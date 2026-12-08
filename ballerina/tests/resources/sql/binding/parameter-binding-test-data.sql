CREATE TABLE IF NOT EXISTS BindingTypes (
  row_id          INTEGER PRIMARY KEY,
  float_type      FLOAT,
  timestamp_type  TIMESTAMP,
  date_type       DATE,
  time_type       TIME,
  time6_type      TIME(6),
  timestamp_array TIMESTAMP ARRAY,
  time_array      TIME ARRAY,
  date_array      DATE ARRAY,
  string_type     VARCHAR(100)
);

INSERT INTO BindingTypes (row_id, timestamp_type, date_type, time_type)
  VALUES (1, '2021-02-03 10:20:30', '1970-01-02', '01:00:00');
