-- Creates the tables of the streaming scenarios empty, in TESTPDB.
WHENEVER SQLERROR EXIT FAILURE
DROP TABLE IF EXISTS testdb.bench_rows PURGE;
DROP TABLE IF EXISTS testdb.bench_noise PURGE;
CREATE TABLE testdb.bench_rows (id NUMBER PRIMARY KEY, pad VARCHAR2(200));
ALTER TABLE testdb.bench_rows ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
-- Not captured. It only writes redo.
CREATE TABLE testdb.bench_noise (pad VARCHAR2(2000));
EXIT;
