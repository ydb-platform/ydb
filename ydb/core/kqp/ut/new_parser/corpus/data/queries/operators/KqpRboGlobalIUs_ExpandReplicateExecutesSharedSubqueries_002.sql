PRAGMA YqlSelect = 'force';
$shared = (SELECT Key, SUM(CAST(Key AS Decimal(22, 9))) AS Value FROM `/Root/KeyValue` GROUP BY Key);
SELECT Unwrap(CAST(SUM(l.Value + r.Value) AS Uint64)) FROM $shared AS l
INNER JOIN $shared AS r ON l.Key = r.Key;
