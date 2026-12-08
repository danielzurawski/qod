CREATE SCHEMA memory.s1.s2;
CREATE TABLE memory.s1.s2.nt (a INTEGER);
CREATE VIEW main.vn AS SELECT * FROM memory.s1.s2.nt;
