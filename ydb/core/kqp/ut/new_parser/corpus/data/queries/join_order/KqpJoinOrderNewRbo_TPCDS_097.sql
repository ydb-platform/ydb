$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: YqlSelect unsupported: JOIN with an asterisk projection */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    *
FROM (
    SELECT
        Avg(ss_list_price) AS B1_LP,
        Count(ss_list_price) AS B1_CNT,
        Count(DISTINCT ss_list_price) AS B1_CNTD
    FROM
        `store_sales`
    WHERE
        ss_quantity BETWEEN 0 AND 5
        AND (
            ss_list_price BETWEEN 11 AND (11 + 10)
            OR ss_coupon_amt BETWEEN 460 AND (460 + 1000)
            OR ss_wholesale_cost BETWEEN 14 AND (14 + 20)
        )
) AS B1
, (
    SELECT
        Avg(ss_list_price) AS B2_LP,
        Count(ss_list_price) AS B2_CNT,
        Count(DISTINCT ss_list_price) AS B2_CNTD
    FROM
        `store_sales`
    WHERE
        ss_quantity BETWEEN 6 AND 10
        AND (
            ss_list_price BETWEEN 91 AND (91 + 10)
            OR ss_coupon_amt BETWEEN 1430 AND (1430 + 1000)
            OR ss_wholesale_cost BETWEEN 32 AND (32 + 20)
        )
) AS B2
, (
    SELECT
        Avg(ss_list_price) AS B3_LP,
        Count(ss_list_price) AS B3_CNT,
        Count(DISTINCT ss_list_price) AS B3_CNTD
    FROM
        `store_sales`
    WHERE
        ss_quantity BETWEEN 11 AND 15
        AND (
            ss_list_price BETWEEN 66 AND (66 + 10)
            OR ss_coupon_amt BETWEEN 920 AND (920 + 1000)
            OR ss_wholesale_cost BETWEEN 4 AND (4 + 20)
        )
) AS B3
, (
    SELECT
        Avg(ss_list_price) AS B4_LP,
        Count(ss_list_price) AS B4_CNT,
        Count(DISTINCT ss_list_price) AS B4_CNTD
    FROM
        `store_sales`
    WHERE
        ss_quantity BETWEEN 16 AND 20
        AND (
            ss_list_price BETWEEN 142 AND (142 + 10)
            OR ss_coupon_amt BETWEEN 3054 AND (3054 + 1000)
            OR ss_wholesale_cost BETWEEN 80 AND (80 + 20)
        )
) AS B4
, (
    SELECT
        Avg(ss_list_price) AS B5_LP,
        Count(ss_list_price) AS B5_CNT,
        Count(DISTINCT ss_list_price) AS B5_CNTD
    FROM
        `store_sales`
    WHERE
        ss_quantity BETWEEN 21 AND 25
        AND (
            ss_list_price BETWEEN 135 AND (135 + 10)
            OR ss_coupon_amt BETWEEN 14180 AND (14180 + 1000)
            OR ss_wholesale_cost BETWEEN 38 AND (38 + 20)
        )
) AS B5
, (
    SELECT
        Avg(ss_list_price) AS B6_LP,
        Count(ss_list_price) AS B6_CNT,
        Count(DISTINCT ss_list_price) AS B6_CNTD
    FROM
        `store_sales`
    WHERE
        ss_quantity BETWEEN 26 AND 30
        AND (
            ss_list_price BETWEEN 28 AND (28 + 10)
            OR ss_coupon_amt BETWEEN 2513 AND (2513 + 1000)
            OR ss_wholesale_cost BETWEEN 42 AND (42 + 20)
        )
) AS B6
LIMIT 100;
