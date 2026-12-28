$rows = AsList(AsStruct(), AsStruct());

SELECT
    COUNT(*) AS nonempty_distinct
FROM (
    SELECT DISTINCT
        *
    FROM
        AS_TABLE($rows)
);

SELECT
    COUNT(*) AS empty_distinct
FROM (
    SELECT DISTINCT
        *
    FROM
        AS_TABLE($rows)
    WHERE
        FALSE
);

SELECT
    COUNT(*) AS nonempty_regular_distinct
FROM (
    SELECT DISTINCT
        *
    FROM
        AS_TABLE(AsList(AsStruct(1 AS x), AsStruct(1 AS x)))
);

SELECT
    COUNT(*) AS empty_regular_distinct
FROM (
    SELECT DISTINCT
        *
    FROM
        AS_TABLE(AsList(AsStruct(1 AS x)))
    WHERE
        FALSE
);

SELECT
    COUNT(*) AS global_aggregation_rows
FROM (
    SELECT
        COUNT(*) AS c
    FROM
        AS_TABLE($rows)
    WHERE
        FALSE
);
