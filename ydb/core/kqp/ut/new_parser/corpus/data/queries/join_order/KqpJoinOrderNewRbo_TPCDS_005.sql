$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: muted */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

$const_0 = cast(0 as decimal(7,2));

$ssr = (
    SELECT
        s_store_id AS store_id,
        Sum(ss_ext_sales_price) AS sales,
        Sum(Coalesce(sr_return_amt, $const_0)) AS returns,
        Sum(ss_net_profit - Coalesce(sr_net_loss, $const_0)) AS profit
    FROM
        `store_sales` as store_sales
    LEFT OUTER JOIN
        `store_returns` as store_returns
    ON
        (ss_item_sk == sr_item_sk AND ss_ticket_number == sr_ticket_number)
    ,
        `date_dim` as date_dim
    ,
        `store` as store
    ,
        `item` as item
    ,
        `promotion` as promotion
    WHERE
        ss_sold_date_sk == d_date_sk
        AND CAST(d_date AS Date) BETWEEN CAST('1998-08-04' AS Date) AND (
            CAST('1998-08-04' AS Date) + DateTime::IntervalFromDays(30)
        )
        AND ss_store_sk == s_store_sk
        AND ss_item_sk == i_item_sk
        AND i_current_price > 50
        AND ss_promo_sk == p_promo_sk
        AND p_channel_tv == 'N'
    GROUP BY
        s_store_id
);

$csr = (
    SELECT
        cp_catalog_page_id AS catalog_page_id,
        Sum(cs_ext_sales_price) AS sales,
        Sum(Coalesce(cr_return_amount, $const_0)) AS returns,
        Sum(cs_net_profit - Coalesce(cr_net_loss, $const_0)) AS profit
    FROM
        `catalog_sales` as catalog_sales
    LEFT OUTER JOIN
        `catalog_returns` as catalog_returns
    ON
        (cs_item_sk == cr_item_sk AND cs_order_number == cr_order_number)
    ,
        `date_dim` as date_dim
    ,
        `catalog_page` as catalog_page
    ,
        `item` as item
    ,
        `promotion` as promotion
    WHERE
        cs_sold_date_sk == d_date_sk
        AND CAST(d_date AS Date) BETWEEN CAST('1998-08-04' AS Date) AND (CAST('1998-08-04' AS Date) + DateTime::IntervalFromDays(30))
        AND cs_catalog_page_sk == cp_catalog_page_sk
        AND cs_item_sk == i_item_sk
        AND i_current_price > 50
        AND cs_promo_sk == p_promo_sk
        AND p_channel_tv == 'N'
    GROUP BY
        cp_catalog_page_id
);

$wsr = (
    SELECT
        web_site_id,
        Sum(ws_ext_sales_price) AS sales,
        Sum(Coalesce(wr_return_amt, $const_0)) AS returns,
        Sum(ws_net_profit - Coalesce(wr_net_loss, $const_0)) AS profit
    FROM
        `web_sales` as web_sales
    LEFT OUTER JOIN
        `web_returns` as web_returns
    ON
        (ws_item_sk == wr_item_sk AND ws_order_number == wr_order_number)
    ,
        `date_dim` as date_dim
    ,
        `web_site` as web_site
    ,
        `item` as item
    ,
        `promotion` as promotion
    WHERE
        ws_sold_date_sk == d_date_sk
        AND CAST(d_date AS Date) BETWEEN CAST('1998-08-04' AS Date) AND (CAST('1998-08-04' AS Date) + DateTime::IntervalFromDays(30))
        AND ws_web_site_sk == web_site_sk
        AND ws_item_sk == i_item_sk
        AND i_current_price > 50
        AND ws_promo_sk == p_promo_sk
        AND p_channel_tv == 'N'
    GROUP BY
        web_site_id
);

SELECT
    channel,
    id,
    Sum(sales) AS sales,
    Sum(returns) AS returns,
    Sum(profit) AS profit
FROM (
    SELECT
        'store channel' AS channel,
        'store' || store_id AS id,
        sales,
        returns,
        profit
    FROM
        $ssr AS ssr
    UNION ALL
    SELECT
        'catalog channel' AS channel,
        'catalog_page' || catalog_page_id AS id,
        sales,
        returns,
        profit
    FROM
        $csr AS csr
    UNION ALL
    SELECT
        'web channel' AS channel,
        'web_site' || web_site_id AS id,
        sales,
        returns,
        profit
    FROM
        $wsr AS wsr
) AS x
GROUP BY
    ROLLUP (channel, id)
ORDER BY
    channel,
    id
LIMIT 100;
