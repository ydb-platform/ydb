/* custom error: Error: Member not found: z */
PRAGMA YqlSelect = 'force';

SELECT
    (
        SELECT
            x.*
        WITHOUT
            x.z
        FROM (
            SELECT
                1 AS a
        ) AS x
        WHERE
            x.a == o.z
    ) AS picked
FROM (
    SELECT
        1 AS z
) AS o;
