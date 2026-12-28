PRAGMA YqlSelect = 'force';
$shared = (SELECT Key, AVG(Key) AS Value FROM `/Root/KeyValue` GROUP BY Key);
SELECT SUM(l.Value + r.Value) FROM $shared AS l INNER JOIN $shared AS r ON l.Key = r.Key;
