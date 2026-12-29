/* custom error: Unknown column: key in correlation name: l */
PRAGMA YqlSelect = 'force';

SELECT
    0 AS value
FROM
    AS_TABLE(AsList(<|other: 0|>)) AS l
JOIN
    AS_TABLE(AsList(<|key: 0|>)) AS r
USING (key);
