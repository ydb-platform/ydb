PRAGMA YqlSelect = 'force';
$shared = (SELECT key, COUNT(*) AS c FROM (SELECT Key AS key FROM `/Root/KeyValue`) GROUP BY key);
SELECT Unwrap(SUM(l.c + r.c)) FROM $shared AS l INNER JOIN $shared AS r ON l.key = r.key;
