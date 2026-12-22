PRAGMA AnsiInForEmptyOrNullableItemsCollections;

$globalKey = 1;

$toDelete = SELECT
    Unwrap(rowKey * 2u) AS rowKey
FROM `/Root/Rows`;

SELECT COUNT(*) FROM $toDelete;

DELETE FROM `/Root/Rows`
ON SELECT Unwrap(rowKey / 2u) AS rowKey FROM $toDelete;

DELETE FROM `/Root/GlobalKeyToRows`
ON SELECT $globalKey AS globalKey, Unwrap(rowKey / 2u) AS rowKey FROM $toDelete;

SELECT COUNT(*) FROM $toDelete;

UPSERT INTO `/Root/Rows` (rowKey, v1, v2) VALUES
    (5u, 1u, 1u);

UPSERT INTO `/Root/GlobalKeyToRows` (globalKey, rowKey) VALUES
    ($globalKey, 5u);

SELECT COUNT(*) FROM $toDelete;

DELETE FROM `/Root/Rows`
ON SELECT Unwrap(rowKey / 2u) AS rowKey FROM $toDelete;

DELETE FROM `/Root/GlobalKeyToRows`
ON SELECT $globalKey AS globalKey, Unwrap(rowKey / 2u) AS rowKey FROM $toDelete;

SELECT COUNT(*) FROM $toDelete;
