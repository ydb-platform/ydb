$offset = 1; $inc = ($x) -> ($x + $offset); $q = (SELECT $inc(id) AS k FROM t); $alias = $q; $offset = 100; SELECT l.k, r.k FROM $q AS l JOIN $alias AS r ON l.k = r.k ORDER BY l.k LIMIT 2;
