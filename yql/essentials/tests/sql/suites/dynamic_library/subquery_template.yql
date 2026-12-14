PRAGMA DynamicLibrary('queries', @@
    DEFINE SUBQUERY $query($value) AS
        SELECT $value AS value;
    END DEFINE;
    EXPORT $query;
@@);

$query = DynamicImport('queries', '$query');

SELECT
    *
FROM
    $query(42)
;
