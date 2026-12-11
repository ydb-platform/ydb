$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root';
PRAGMA YqlSelect = 'force';

SELECT
    c_count,
    Count(*) AS custdist
FROM (
    SELECT
        c_custkey,
        Count(o_orderkey) AS c_count
    FROM
        `customer` as customer
    LEFT OUTER JOIN
        `orders` as orders
    ON
        c_custkey == o_custkey
        AND o_comment NOT LIKE '%special%requests%'
    GROUP BY
        c_custkey
)
GROUP BY
    c_count
ORDER BY
    custdist DESC,
    c_count DESC
;
