$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    s_store_name,
    i_item_desc,
    sc.revenue,
    i_current_price,
    i_wholesale_cost,
    i_brand
FROM
    `store`
,
    `item`
, (
    SELECT
        ss_store_sk,
        Avg(revenue) AS ave
    FROM (
        SELECT
            ss_store_sk,
            ss_item_sk,
            Sum(ss_sales_price) AS revenue
        FROM
            `store_sales`
        ,
            `date_dim`
        WHERE
            ss_sold_date_sk == d_date_sk AND d_month_seq BETWEEN $to_decimal(1212) AND $to_decimal(1212 + 11)
        GROUP BY
            ss_store_sk,
            ss_item_sk
    ) AS sa
    GROUP BY
        ss_store_sk
) AS sb
, (
    SELECT
        ss_store_sk,
        ss_item_sk,
        Sum(ss_sales_price) AS revenue
    FROM
        `store_sales`
    ,
        `date_dim`
    WHERE
        ss_sold_date_sk == d_date_sk AND d_month_seq BETWEEN $to_decimal(1212) AND $to_decimal(1212 + 11)
    GROUP BY
        ss_store_sk,
        ss_item_sk
) AS sc
WHERE
    sb.ss_store_sk == sc.ss_store_sk
    AND sc.revenue <= CAST("0.1" as decimal(35,2)) * sb.ave
    AND s_store_sk == sc.ss_store_sk
    AND i_item_sk == sc.ss_item_sk
ORDER BY
    s_store_name,
    i_item_desc
LIMIT 100;
