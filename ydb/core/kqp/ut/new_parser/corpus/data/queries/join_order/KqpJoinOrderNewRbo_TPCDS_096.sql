$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    CASE
        WHEN (
            SELECT
                Count(*)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 1 AND 20
        ) > 25437 THEN (
            SELECT
                Avg(ss_ext_discount_amt)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 1 AND 20
        )
        ELSE (
            SELECT
                Avg(ss_net_profit)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 1 AND 20
        )
    END AS bucket1,
    CASE
        WHEN (
            SELECT
                Count(*)
            FROM
                `store_sales`
            WHERE
                ss_quantity BETWEEN 21 AND 40
        ) > 22746 THEN (
            SELECT
                Avg(ss_ext_discount_amt)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 21 AND 40
        )
        ELSE (
            SELECT
                Avg(ss_net_profit)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 21 AND 40
        )
    END AS bucket2,
    CASE
        WHEN (
            SELECT
                Count(*)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 41 AND 60
        ) > 9387 THEN (
            SELECT
                Avg(ss_ext_discount_amt)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 41 AND 60
        )
        ELSE (
            SELECT
                Avg(ss_net_profit)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 41 AND 60
        )
    END AS bucket3,
    CASE
        WHEN (
            SELECT
                Count(*)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 61 AND 80
        ) > 10098 THEN (
            SELECT
                Avg(ss_ext_discount_amt)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 61 AND 80
        )
        ELSE (
            SELECT
                Avg(ss_net_profit)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 61 AND 80
        )
    END AS bucket4,
    CASE
        WHEN (
            SELECT
                Count(*)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 81 AND 100
        ) > 18213 THEN (
            SELECT
                Avg(ss_ext_discount_amt)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 81 AND 100
        )
        ELSE (
            SELECT
                Avg(ss_net_profit)
            FROM
                `store_sales` as store_sales
            WHERE
                ss_quantity BETWEEN 81 AND 100
        )
    END AS bucket5
FROM
    `reason` as reason
WHERE
    r_reason_sk == 1
;
