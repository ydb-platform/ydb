/* custom error: Unknown column: _yql_key in correlation name: l */
PRAGMA YqlSelect = 'force';

SELECT
    l._yql_key AS key
FROM
    AS_TABLE(AsList(<|_yql_key: 0|>)) AS l
JOIN
    AS_TABLE(AsList(<|_yql_key: 0|>)) AS r
USING (_yql_key);
