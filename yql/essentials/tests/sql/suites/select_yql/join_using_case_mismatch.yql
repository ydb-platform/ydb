/* custom error: No such column: key */
PRAGMA YqlSelect = 'force';

SELECT
    0 AS value
FROM
    AS_TABLE(AsList(<|key: 0|>)) AS l
JOIN
    AS_TABLE(AsList(<|Key: 0|>)) AS r
USING (key);
