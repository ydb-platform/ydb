/* custom error: Unable to use twice same qualified asterisk. Invalid source: x */
PRAGMA YqlSelect = 'force';

SELECT
    x.*,
    x.*
FROM (
    VALUES
        (1)
) AS x (
    a
);
