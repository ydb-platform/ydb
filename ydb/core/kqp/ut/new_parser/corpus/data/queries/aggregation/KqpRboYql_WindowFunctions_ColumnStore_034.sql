PRAGMA YqlSelect = "force";

SELECT a, b, h, e,
    Sum(e) OVER w AS nearby_sum,
    Count(e) OVER w AS nearby_count
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY h
    RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING
)
ORDER BY a;
