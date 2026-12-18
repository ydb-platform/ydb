$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
/* custom error: Window and aggregation functions are not allowed in this context */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

$zero = CAST(0 as Decimal(7,2));
$one = CAST(1 as Decimal(7,2));
$const_10000 = CAST(10000 as Decimal(7,2));

SELECT
    channel,
    item,
    return_ratio,
    return_rank,
    currency_rank
FROM (
    SELECT
        'web' AS channel,
        web.item,
        web.return_ratio,
        web.return_rank,
        web.currency_rank
    FROM (
        SELECT
            item,
            return_ratio,
            currency_ratio,
            Rank() OVER (
                ORDER BY
                    return_ratio
            ) AS return_rank,
            Rank() OVER (
                ORDER BY
                    currency_ratio
            ) AS currency_rank
        FROM (
            SELECT
                ws.ws_item_sk AS item,
                (
                    CAST(Sum(Coalesce(wr.wr_return_quantity, 0)) AS Decimal (15, 4))
                    / CAST(Sum(Coalesce(ws.ws_quantity, 0)) AS Decimal (15, 4))
                ) AS return_ratio,
                (
                    CAST(Sum(Coalesce(wr.wr_return_amt, $zero)) AS Decimal (15, 4))
                    / CAST(Sum(Coalesce(ws.ws_net_paid, $zero)) AS Decimal (15, 4))
                ) AS currency_ratio
            FROM
                `web_sales` AS ws
            LEFT OUTER JOIN
                `web_returns` AS wr
            ON
                (
                    ws.ws_order_number == wr.wr_order_number
                    AND ws.ws_item_sk == wr.wr_item_sk
                )
            ,
                `date_dim`
            WHERE
                wr.wr_return_amt > $const_10000
                AND ws.ws_net_profit > $one
                AND ws.ws_net_paid > $zero
                AND ws.ws_quantity > $zero
                AND ws_sold_date_sk == d_date_sk
                AND d_year == 2000
                AND d_moy == 12
            GROUP BY
                ws.ws_item_sk
        ) AS in_web
    ) AS web
    WHERE
        (
            web.return_rank <= 10
            OR
            web.currency_rank <= 10
        )
    UNION
    SELECT
        'catalog' AS channel,
        catalog.item,
        catalog.return_ratio,
        catalog.return_rank,
        catalog.currency_rank
    FROM (
        SELECT
            item,
            return_ratio,
            currency_ratio,
            Rank() OVER (
                ORDER BY
                    return_ratio
            ) AS return_rank,
            Rank() OVER (
                ORDER BY
                    currency_ratio
            ) AS currency_rank
        FROM (
            SELECT
                cs.cs_item_sk AS item,
                (
                    CAST(Sum(Coalesce(cr.cr_return_quantity, 0)) AS Decimal (15, 4))
                    / CAST(Sum(Coalesce(cs.cs_quantity, 0)) AS Decimal (15, 4))
                ) AS return_ratio,
                (
                    CAST(Sum(Coalesce(cr.cr_return_amount, $zero)) AS Decimal (15, 4))
                    / CAST(Sum(Coalesce(cs.cs_net_paid, $zero)) AS Decimal (15, 4))
                ) AS currency_ratio
            FROM
                `catalog_sales` AS cs
            LEFT OUTER JOIN
                `catalog_returns` AS cr
            ON
                (
                    cs.cs_order_number == cr.cr_order_number
                    AND cs.cs_item_sk == cr.cr_item_sk
                )
            ,
                `date_dim`
            WHERE
                cr.cr_return_amount > $const_10000
                AND cs.cs_net_profit > $one
                AND cs.cs_net_paid > $zero
                AND cs.cs_quantity > $zero
                AND cs_sold_date_sk == d_date_sk
                AND d_year == 2000
                AND d_moy == 12
            GROUP BY
                cs.cs_item_sk
        ) AS in_cat
    ) AS catalog
    WHERE
        (
            catalog.return_rank <= 10
            OR
            catalog.currency_rank <= 10
        )
    UNION
    SELECT
        'store' AS channel,
        store.item,
        store.return_ratio,
        store.return_rank,
        store.currency_rank
    FROM (
        SELECT
            item,
            return_ratio,
            currency_ratio,
            Rank() OVER (
                ORDER BY
                    return_ratio
            ) AS return_rank,
            Rank() OVER (
                ORDER BY
                    currency_ratio
            ) AS currency_rank
        FROM (
            SELECT
                sts.ss_item_sk AS item,
                (
                    CAST(Sum(Coalesce(sr.sr_return_quantity, 0)) AS Decimal (15, 4))
                    / CAST(Sum(Coalesce(sts.ss_quantity, 0)) AS Decimal (15, 4))
                ) AS return_ratio,
                (
                    CAST(Sum(Coalesce(sr.sr_return_amt, $zero)) AS Decimal (15, 4))
                    / CAST(Sum(Coalesce(sts.ss_net_paid, $zero)) AS Decimal (15, 4))
                ) AS currency_ratio
            FROM
                `store_sales` AS sts
            LEFT OUTER JOIN
                `store_returns` AS sr
            ON
                (sts.ss_ticket_number == sr.sr_ticket_number AND sts.ss_item_sk == sr.sr_item_sk)
            ,
                `date_dim`
            WHERE
                sr.sr_return_amt > $const_10000
                AND sts.ss_net_profit > $one
                AND sts.ss_net_paid > $zero
                AND sts.ss_quantity > $zero
                AND ss_sold_date_sk == d_date_sk
                AND d_year == 2000
                AND d_moy == 12
            GROUP BY
                sts.ss_item_sk
        ) AS in_store
    ) AS store
    WHERE
        (
            store.return_rank <= 10
            OR
            store.currency_rank <= 10
        )
) AS a
ORDER BY
    1,
    4,
    5,
    2
LIMIT 100;
