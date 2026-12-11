WITH c(k) AS (SELECT id + 1 FROM t) SELECT l.k AS a, r.k AS b FROM c AS l JOIN c AS r ON l.k = r.k;
