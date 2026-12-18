SELECT a, MAX_BY(value, id), MIN_BY(value, value) FROM t GROUP BY a;
