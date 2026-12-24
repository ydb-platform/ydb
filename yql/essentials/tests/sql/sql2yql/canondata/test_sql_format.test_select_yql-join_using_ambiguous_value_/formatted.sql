/* custom error: Column reference is ambiguous: value */
PRAGMA YqlSelect = 'force';

SELECT
    value
FROM
    AS_TABLE(AsList(<|key: 0, value: 'l'|>)) AS l
JOIN
    AS_TABLE(AsList(<|key: 0, value: 'r'|>)) AS r
USING (key);
