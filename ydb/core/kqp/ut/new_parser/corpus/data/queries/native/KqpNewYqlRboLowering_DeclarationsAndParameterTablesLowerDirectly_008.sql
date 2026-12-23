UPDATE t ON SELECT id, a + 1 AS a FROM t WHERE id > 0;
