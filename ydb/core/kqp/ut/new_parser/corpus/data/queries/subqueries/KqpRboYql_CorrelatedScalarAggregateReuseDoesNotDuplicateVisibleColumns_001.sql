PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

$totals = (
    SELECT
        k AS group_key,
        Sum(v) AS total
    FROM `/Root/sales`
    GROUP BY k
);

SELECT
    a.group_key
FROM $totals AS a
WHERE a.total > (
    SELECT
        Avg(total)
    FROM $totals AS b
    WHERE a.group_key == b.group_key
)
ORDER BY a.group_key;
