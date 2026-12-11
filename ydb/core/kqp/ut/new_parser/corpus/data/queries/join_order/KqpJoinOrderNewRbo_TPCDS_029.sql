$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: YqlSelect unsupported: opt_set_quantifier */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

SELECT
    Count(*)
FROM (
    (
        SELECT DISTINCT
            COALESCE(c_last_name,'') as c_last_name,
            COALESCE(c_first_name,'') as c_first_name,
            UNWRAP(COALESCE(cast(d_date as date), cast(0 as Date))) as d_date
        FROM
            `store_sales` as store_sales
        ,
            `date_dim` as date_dim
        ,
            `customer` as customer
        WHERE
            store_sales.ss_sold_date_sk == date_dim.d_date_sk
            AND store_sales.ss_customer_sk == customer.c_customer_sk
            AND d_month_seq BETWEEN 1212 AND 1212 + 11
    )
    EXCEPT
    (
        SELECT DISTINCT
            COALESCE(c_last_name,'') as c_last_name,
            COALESCE(c_first_name,'') as c_first_name,
            UNWRAP(COALESCE(cast(d_date as date), cast(0 as Date))) as d_date
        FROM
            `catalog_sales` as catalog_sales
        ,
            `date_dim` as date_dim
        ,
            `customer` as customer
        WHERE
            catalog_sales.cs_sold_date_sk == date_dim.d_date_sk
            AND catalog_sales.cs_bill_customer_sk == customer.c_customer_sk
            AND d_month_seq BETWEEN 1212 AND 1212 + 11
    )
    EXCEPT
    (
        SELECT DISTINCT
            COALESCE(c_last_name,'') as c_last_name,
            COALESCE(c_first_name,'') as c_first_name,
            UNWRAP(COALESCE(cast(d_date as date), cast(0 as Date))) as d_date
        FROM
            `web_sales` as web_sales
        ,
            `date_dim` as date_dim
        ,
            `customer` as customer
        WHERE
            web_sales.ws_sold_date_sk == date_dim.d_date_sk
            AND web_sales.ws_bill_customer_sk == customer.c_customer_sk
            AND d_month_seq BETWEEN 1212 AND 1212 + 11
    )
) AS cool_cust;
