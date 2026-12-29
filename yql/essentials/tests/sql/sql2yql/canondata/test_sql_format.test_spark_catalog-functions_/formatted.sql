SELECT
    name,
    is_aggregate,
    min_args,
    max_args,
    arg_names
FROM
    SparkFunctions()
WHERE
    name IN ('count', 'pi', 'log', 'coalesce', 'raise_error') OR max_args IS NULL
ORDER BY
    name
;
