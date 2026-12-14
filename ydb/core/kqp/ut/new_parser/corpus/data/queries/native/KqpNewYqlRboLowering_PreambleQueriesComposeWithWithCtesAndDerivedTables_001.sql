$q = SELECT id FROM t; $r = (SELECT id + 1 AS k FROM $q); WITH c AS (SELECT k FROM $r) SELECT d.k FROM (SELECT k FROM c) AS d WHERE d.k > 0;
