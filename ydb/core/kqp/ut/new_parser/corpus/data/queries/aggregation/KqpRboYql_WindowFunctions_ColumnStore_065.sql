PRAGMA YqlSelect = "force";

SELECT a, b, c, e,
    Rank() OVER w AS rank_in_group,
    Count(e) OVER w AS trailing_count,
    Avg(e) OVER w AS trailing_avg
FROM `/Root/t1`
WINDOW w AS (
    PARTITION BY b
    ORDER BY c, a
    ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING
)
ORDER BY a;
