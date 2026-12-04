/* custom error: Unable to use twice same qualified asterisk. Invalid source: x */
PRAGMA YqlSelect = 'force';

SELECT
    x.*,
    x.*
WITHOUT
    x.a
FROM (
    SELECT
        1 AS a
) AS x;
