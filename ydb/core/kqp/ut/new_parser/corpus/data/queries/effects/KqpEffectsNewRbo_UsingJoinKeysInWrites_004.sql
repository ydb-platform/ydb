INSERT INTO UsingOutput (k,v) SELECT k, COALESCE(l.v,r.v) FROM UsingLeft AS l FULL JOIN UsingRight AS r USING(k);
