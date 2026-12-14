$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
$round = ($x,$_y) -> {return $x;};
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

$zero = cast(0 as decimal(7,2));

$ws = (
    SELECT
        d_year AS ws_sold_year,
        ws_item_sk,
        ws_bill_customer_sk AS ws_customer_sk,
        Sum(ws_quantity) AS ws_qty,
        Sum(ws_wholesale_cost) AS ws_wc,
        Sum(ws_sales_price) AS ws_sp
    FROM
        `web_sales`
    LEFT JOIN
        `web_returns`
    ON
        wr_order_number == ws_order_number AND ws_item_sk == wr_item_sk
    JOIN
        `date_dim`
    ON
        ws_sold_date_sk == d_date_sk
    WHERE
        wr_order_number IS NULL
    GROUP BY
        d_year,
        ws_item_sk,
        ws_bill_customer_sk
);

$cs = (
    SELECT
        d_year AS cs_sold_year,
        cs_item_sk,
        cs_bill_customer_sk AS cs_customer_sk,
        Sum(cs_quantity) AS cs_qty,
        Sum(cs_wholesale_cost) AS cs_wc,
        Sum(cs_sales_price) AS cs_sp
    FROM
        `catalog_sales`
    LEFT JOIN
        `catalog_returns`
    ON
        cr_order_number == cs_order_number AND cs_item_sk == cr_item_sk
    JOIN
        `date_dim`
    ON
        cs_sold_date_sk == d_date_sk
    WHERE
        cr_order_number IS NULL
    GROUP BY
        d_year,
        cs_item_sk,
        cs_bill_customer_sk
);

$ss = (
    SELECT
        d_year AS ss_sold_year,
        ss_item_sk,
        ss_customer_sk,
        Sum(ss_quantity) AS ss_qty,
        Sum(ss_wholesale_cost) AS ss_wc,
        Sum(ss_sales_price) AS ss_sp
    FROM
        `store_sales`
    LEFT JOIN
        `store_returns`
    ON
        sr_ticket_number == ss_ticket_number AND ss_item_sk == sr_item_sk
    JOIN
        `date_dim`
    ON
        ss_sold_date_sk == d_date_sk
    WHERE
        sr_ticket_number IS NULL
    GROUP BY
        d_year,
        ss_item_sk,
        ss_customer_sk
);

SELECT
    ss_sold_year,
    ss_item_sk,
    ss_customer_sk,
    $round((ss_qty / (Coalesce(ws_qty, 0) + Coalesce(cs_qty, 0))), 2) AS ratio,
    ss_qty AS store_qty,
    ss_wc AS store_wholesale_cost,
    ss_sp AS store_sales_price,
    Coalesce(ws_qty, 0) + Coalesce(cs_qty, 0) AS other_chan_qty,
    Coalesce(ws_wc, $zero) + Coalesce(cs_wc, $zero) AS other_chan_wholesale_cost,
    Coalesce(ws_sp, $zero) + Coalesce(cs_sp, $zero) AS other_chan_sales_price
FROM
    $ss AS ss
LEFT JOIN
    $ws AS ws
ON
    (
        ws_sold_year == ss_sold_year
        AND ws_item_sk == ss_item_sk
        AND ws_customer_sk == ss_customer_sk
    )
LEFT JOIN
    $cs AS cs
ON
    (
        cs_sold_year == ss_sold_year
        AND cs_item_sk == ss_item_sk
        AND cs_customer_sk == ss_customer_sk
    )
WHERE
    (Coalesce(ws_qty, 0) > 0 OR Coalesce(cs_qty, 0) > 0) AND ss_sold_year == 2000
ORDER BY
    ss_sold_year,
    ss_item_sk,
    ss_customer_sk,
    ss_qty DESC,
    ss_wc DESC,
    ss_sp DESC,
    other_chan_qty,
    other_chan_wholesale_cost,
    other_chan_sales_price,
    ratio
LIMIT 100;
