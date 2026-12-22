$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: YqlSelect unsupported: GROUP BY aliases */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;
PRAGMA YqlSelectAllowUnnamedGroupByExpr;

$frequent_ss_items = (
    SELECT
        Substring(CAST(i_item_desc AS String), 1, 30) AS itemdesc,
        i_item_sk AS item_sk,
        d_date AS solddate,
        Count(*) AS cnt
    FROM
        `store_sales`
    ,
        `date_dim`
    ,
        `item`
    WHERE
        ss_sold_date_sk == d_date_sk
        AND ss_item_sk == i_item_sk
        AND d_year IN (1999, 1999 + 1, 1999 + 2, 1999 + 3)
    GROUP BY
        Substring(CAST(i_item_desc AS String), 1, 30),
        i_item_sk,
        d_date
    HAVING
        Count(*) > 4
);

$max_store_sales = (
    SELECT
        Max(csales) AS tpcds_cmax
    FROM (
        SELECT
            c_customer_sk,
            Sum(ss_quantity * ss_sales_price) AS csales
        FROM
            `store_sales`
        ,
            `customer`
        ,
            `date_dim`
        WHERE
            ss_customer_sk == c_customer_sk
            AND ss_sold_date_sk == d_date_sk
            AND d_year IN (1999, 1999 + 1, 1999 + 2, 1999 + 3)
        GROUP BY
            c_customer_sk
    )
);

$best_ss_customer = (
    SELECT
        c_customer_sk,
        Sum(ss_quantity * ss_sales_price) AS ssales
    FROM
        `store_sales`
    ,
        `customer`
    WHERE
        ss_customer_sk == c_customer_sk
    GROUP BY
        c_customer_sk
    HAVING
        Sum(ss_quantity * ss_sales_price) > cast("0.95" as decimal(35,2)) * (
            SELECT
                *
            FROM
                $max_store_sales
        )
);

SELECT
    Sum(sales)
FROM (
    SELECT
        cs_quantity * cs_list_price AS sales
    FROM
        `catalog_sales`
    ,
        `date_dim`
    WHERE
        d_year == 1999
        AND d_moy == 1
        AND cs_sold_date_sk == d_date_sk
        AND cs_item_sk IN (
            SELECT
                item_sk
            FROM
                $frequent_ss_items
        )
        AND cs_bill_customer_sk IN (
            SELECT
                c_customer_sk
            FROM
                $best_ss_customer
        )
    UNION ALL
    SELECT
        ws_quantity * ws_list_price AS sales
    FROM
        `web_sales`
    ,
        `date_dim`
    WHERE
        d_year == 1999
        AND d_moy == 1
        AND ws_sold_date_sk == d_date_sk
        AND ws_item_sk IN (
            SELECT
                item_sk
            FROM
                $frequent_ss_items
        )
        AND ws_bill_customer_sk IN (
            SELECT
                c_customer_sk
            FROM
                $best_ss_customer
        )
)
LIMIT 100;

$frequent_ss_items = (
    SELECT
        Substring(CAST(i_item_desc AS String), 1, 30) AS itemdesc,
        i_item_sk AS item_sk,
        d_date AS solddate,
        Count(*) AS cnt
    FROM
        `store_sales`
    ,
        `date_dim`
    ,
        `item`
    WHERE
        ss_sold_date_sk == d_date_sk
        AND ss_item_sk == i_item_sk
        AND d_year IN (1999, 1999 + 1, 1999 + 2, 1999 + 3)
    GROUP BY
        Substring(CAST(i_item_desc AS String), 1, 30),
        i_item_sk,
        d_date
    HAVING
        Count(*) > 4
);

$max_store_sales = (
    SELECT
        Max(csales) AS tpcds_cmax
    FROM (
        SELECT
            c_customer_sk,
            Sum(ss_quantity * ss_sales_price) AS csales
        FROM
            `store_sales`
        ,
            `customer`
        ,
            `date_dim`
        WHERE
            ss_customer_sk == c_customer_sk
            AND ss_sold_date_sk == d_date_sk
            AND d_year IN (1999, 1999 + 1, 1999 + 2, 1999 + 3)
        GROUP BY
            c_customer_sk
    )
);

$best_ss_customer = (
    SELECT
        c_customer_sk,
        Sum(ss_quantity * ss_sales_price) AS ssales
    FROM
        `store_sales`
    ,
        `customer`
    WHERE
        ss_customer_sk == c_customer_sk
    GROUP BY
        c_customer_sk
    HAVING
        Sum(ss_quantity * ss_sales_price) > cast("0.95" as decimal(35,2)) * (
            SELECT
                *
            FROM
                $max_store_sales
        )
);

SELECT
    c_last_name,
    c_first_name,
    sales
FROM (
    SELECT
        c_last_name,
        c_first_name,
        Sum(cs_quantity * cs_list_price) AS sales
    FROM
        `catalog_sales`
    ,
        `customer`
    ,
        `date_dim`
    WHERE
        d_year == 1999
        AND d_moy == 1
        AND cs_sold_date_sk == d_date_sk
        AND cs_item_sk IN (
            SELECT
                item_sk
            FROM
                $frequent_ss_items
        )
        AND cs_bill_customer_sk IN (
            SELECT
                c_customer_sk
            FROM
                $best_ss_customer
        )
        AND cs_bill_customer_sk == c_customer_sk
    GROUP BY
        c_last_name,
        c_first_name
    UNION ALL
    SELECT
        c_last_name,
        c_first_name,
        Sum(ws_quantity * ws_list_price) AS sales
    FROM
        `web_sales`
    ,
        `customer`
    ,
        `date_dim`
    WHERE
        d_year == 1999
        AND d_moy == 1
        AND ws_sold_date_sk == d_date_sk
        AND ws_item_sk IN (
            SELECT
                item_sk
            FROM
                $frequent_ss_items
        )
        AND ws_bill_customer_sk IN (
            SELECT
                c_customer_sk
            FROM
                $best_ss_customer
        )
        AND ws_bill_customer_sk == c_customer_sk
    GROUP BY
        c_last_name,
        c_first_name
)
ORDER BY
    c_last_name,
    c_first_name,
    sales
LIMIT 100;
