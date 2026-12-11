INSERT INTO UsingOutput (k,v) SELECT k, COALESCE(l.v,r.v) FROM UsingLeft AS l INNER JOIN UsingRight AS r USING(k);
