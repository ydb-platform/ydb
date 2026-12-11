PRAGMA AnsiInForEmptyOrNullableItemsCollections;

$globalKey = 1;

$toDelete = SELECT
    r.rowKey AS rowKey
FROM `/Root/GlobalKeyToRows` AS l
INNER JOIN `/Root/Rows` AS r ON l.rowKey = r.rowKey
WHERE l.globalKey = $globalKey;

DELETE FROM `/Root/Rows`
ON SELECT rowKey FROM $toDelete;

DELETE FROM `/Root/GlobalKeyToRows`
ON SELECT $globalKey AS globalKey, rowKey FROM $toDelete;
