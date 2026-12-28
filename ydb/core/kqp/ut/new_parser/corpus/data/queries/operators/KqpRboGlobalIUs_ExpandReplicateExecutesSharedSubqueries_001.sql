PRAGMA YqlSelect = 'force';
$shared = (SELECT Key, SUM(Key) AS Value FROM `/Root/KeyValue` WHERE Key > 0 GROUP BY Key);
SELECT Unwrap(SUM(l.Value + r.Value)) FROM $shared AS l
INNER JOIN $shared AS r ON l.Key = r.Key;
