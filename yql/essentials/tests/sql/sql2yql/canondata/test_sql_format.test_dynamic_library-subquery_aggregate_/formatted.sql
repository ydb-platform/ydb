PRAGMA DynamicLibrary('queries', @@
    DEFINE SUBQUERY $query($rows) AS
        SELECT
            COUNT(*) AS count,
            SUM(value) AS total
        FROM AS_TABLE($rows);
    END DEFINE;
    EXPORT $query;
@@);

$query = DynamicImport('queries', '$query');
$rows = AsList(AsStruct(0 AS value), AsStruct(2 AS value), AsStruct(3 AS value));

SELECT
    *
FROM
    $query($rows)
;

SELECT
    *
FROM
    $query(ListTake($rows, 0))
;
