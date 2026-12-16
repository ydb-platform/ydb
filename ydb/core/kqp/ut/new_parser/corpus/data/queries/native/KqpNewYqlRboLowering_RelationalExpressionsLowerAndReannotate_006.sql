SELECT id, id AS widened, value FROM t UNION ALL SELECT id, a, value FROM t;
