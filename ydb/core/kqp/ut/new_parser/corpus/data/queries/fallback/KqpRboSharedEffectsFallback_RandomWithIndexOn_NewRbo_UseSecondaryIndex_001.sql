$globalKey = 1;
$addRows = SELECT 1 AS v1, 2 AS v2;

$rowKeys = SELECT rowKey FROM `/Root/GlobalKeyToRows` WHERE globalKey = $globalKey;

$existingRows = SELECT rowKey, v1, v2 FROM `/Root/Rows` WHERE rowKey IN $rowKeys;

$rowUpdates = SELECT
    r.rowKey ?? CAST(RandomNumber(r.rowKey) AS Uint64) AS rowKey,
    l.v1 AS v1,
    l.v2 AS v2
FROM $addRows AS l
LEFT JOIN $existingRows AS r
ON l.v1 = r.v1 AND l.v2 = r.v2;

REPLACE INTO `/Root/Rows`
SELECT rowKey, v1, v2 FROM $rowUpdates;

REPLACE INTO `/Root/GlobalKeyToRows`
SELECT $globalKey AS globalKey, rowKey FROM $rowUpdates;
