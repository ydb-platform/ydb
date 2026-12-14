--!syntax_v1

PRAGMA AnsiInForEmptyOrNullableItemsCollections;

DECLARE $k AS Uint64;

DECLARE $rows AS List<
    Struct<
        k2: Uint64,
        v1: Uint64,
        v2: Uint64
    >
>;

$k2_by_k1 = (
    SELECT k2 FROM `/Root/Rows`
    WHERE k1 = $k
);

$new_rows = (
    SELECT * FROM AS_TABLE($rows)
    WHERE k2 NOT IN COMPACT $k2_by_k1
);

SELECT COUNT(*) FROM $new_rows;

SELECT * FROM $new_rows LIMIT 1000;

$other_transformation = (
    SELECT $k * 10 AS k1, k2, v1 + v2 AS v1, v1 * v2 AS v2 FROM $new_rows
);

UPSERT INTO `/Root/Rows`
SELECT * FROM $other_transformation;
