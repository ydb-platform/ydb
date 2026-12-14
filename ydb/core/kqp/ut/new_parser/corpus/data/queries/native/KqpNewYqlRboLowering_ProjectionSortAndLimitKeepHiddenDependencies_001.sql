PRAGMA YqlSelect = 'force'; SELECT id + 1 AS next FROM t WHERE id > 0 ORDER BY a + 2 DESC LIMIT 5 OFFSET 1;
