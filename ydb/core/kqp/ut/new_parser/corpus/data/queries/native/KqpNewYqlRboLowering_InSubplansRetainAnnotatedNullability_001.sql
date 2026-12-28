SELECT value IN (SELECT value FROM t), id IN (SELECT id FROM t) FROM t;
