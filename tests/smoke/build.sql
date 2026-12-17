CREATE TABLE smoke_file AS
SELECT * FROM read_csv('/smoke-input/stations.csv', header = true);
