$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: Window and aggregation functions are not allowed in this context */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    *
FROM (
    SELECT
        i_category,
        i_class,
        i_brand,
        s_store_name,
        s_company_name,
        d_moy,
        Sum(ss_sales_price) AS sum_sales,
        Avg(Sum(ss_sales_price)) OVER (
            PARTITION BY
                i_category,
                i_brand,
                s_store_name,
                s_company_name
        ) AS avg_monthly_sales
    FROM
        `item`
    ,
        `store_sales`
    ,
        `date_dim`
    ,
        `store`
    WHERE
        ss_item_sk == i_item_sk
        AND ss_sold_date_sk == d_date_sk
        AND ss_store_sk == s_store_sk
        AND d_year IN (2000)
        AND (
            (
                i_category IN ('Home', 'Books', 'Electronics')
                AND i_class IN ('wallpaper', 'parenting', 'musical')
            )
            OR (
                i_category IN ('Shoes', 'Jewelry', 'Men')
                AND i_class IN ('womens', 'birdal', 'pants')
            )
        )
    GROUP BY
        i_category,
        i_class,
        i_brand,
        s_store_name,
        s_company_name,
        d_moy
) AS tmp1
WHERE
    CASE
        WHEN (avg_monthly_sales != cast(0 as decimal(35,2))) THEN (
            abs(sum_sales - avg_monthly_sales) / avg_monthly_sales
        )
        ELSE NULL
    END > cast("0.1" as decimal(35,2))
ORDER BY
    sum_sales - avg_monthly_sales,
    s_store_name
LIMIT 100;
