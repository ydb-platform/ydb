--!syntax_v1

PRAGMA AnsiInForEmptyOrNullableItemsCollections;

DECLARE $k AS Uint64;

$deleted_rows = (
    SELECT k1, k2 FROM `/Root/Rows`
    WHERE k1 = $k
);

SELECT COUNT(*) FROM $deleted_rows;

DELETE FROM `/Root/Rows` ON
SELECT * FROM $deleted_rows;
