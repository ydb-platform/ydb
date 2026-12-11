$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
                $to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
                $round = ($x,$y) -> {return $x;};
            PRAGMA TablePathPrefix = '/Root/test/ds';
/* dqfile can not */
/* hybridfile can not - missing langver support */
PRAGMA YqlSelect = 'force';
PRAGMA AnsiImplicitCrossJoin;

$sr_items = (
    SELECT
        i_item_id AS item_id,
        Sum(sr_return_quantity) AS sr_item_qty
    FROM
        `store_returns`
    ,
        `item`
    ,
        `date_dim`
    WHERE
        sr_item_sk == i_item_sk
        AND d_date IN (
            SELECT
                d_date
            FROM
                `date_dim`
            WHERE
                d_week_seq IN (
                    SELECT
                        d_week_seq
                    FROM
                        `date_dim`
                    WHERE
                        CAST(d_date AS Date) IN (
                            CAST('1998-01-02' AS Date),
                            CAST('1998-10-15' AS Date),
                            CAST('1998-11-10' AS Date)
                        )
                )
        )
        AND sr_returned_date_sk == d_date_sk
    GROUP BY
        i_item_id
);

$cr_items = (
    SELECT
        i_item_id AS item_id,
        Sum(cr_return_quantity) AS cr_item_qty
    FROM
        `catalog_returns`
    ,
        `item`
    ,
        `date_dim`
    WHERE
        cr_item_sk == i_item_sk
        AND d_date IN (
            SELECT
                d_date
            FROM
                `date_dim`
            WHERE
                d_week_seq IN (
                    SELECT
                        d_week_seq
                    FROM
                        `date_dim`
                    WHERE
                        CAST(d_date AS Date) IN (
                            CAST('1998-01-02' AS Date),
                            CAST('1998-10-15' AS Date),
                            CAST('1998-11-10' AS Date)
                        )
                )
        )
        AND cr_returned_date_sk == d_date_sk
    GROUP BY
        i_item_id
);

$wr_items = (
    SELECT
        i_item_id AS item_id,
        Sum(wr_return_quantity) AS wr_item_qty
    FROM
        `web_returns`
    ,
        `item`
    ,
        `date_dim`
    WHERE
        wr_item_sk == i_item_sk
        AND d_date IN (
            SELECT
                d_date
            FROM
                `date_dim`
            WHERE
                d_week_seq IN (
                    SELECT
                        d_week_seq
                    FROM
                        `date_dim`
                    WHERE
                        CAST(d_date AS Date) IN (
                            CAST('1998-01-02' AS Date),
                            CAST('1998-10-15' AS Date),
                            CAST('1998-11-10' AS Date)
                        )
                )
        )
        AND wr_returned_date_sk == d_date_sk
    GROUP BY
        i_item_id
);

SELECT
    sr_items.item_id,
    sr_item_qty,
    sr_item_qty / (sr_item_qty + cr_item_qty + wr_item_qty) / 3.0 * 100 AS sr_dev,
    cr_item_qty,
    cr_item_qty / (sr_item_qty + cr_item_qty + wr_item_qty) / 3.0 * 100 AS cr_dev,
    wr_item_qty,
    wr_item_qty / (sr_item_qty + cr_item_qty + wr_item_qty) / 3.0 * 100 AS wr_dev,
    (sr_item_qty + cr_item_qty + wr_item_qty) / 3.0 AS average
FROM
    $sr_items AS sr_items
,
    $cr_items AS cr_items
,
    $wr_items AS wr_items
WHERE
    sr_items.item_id == cr_items.item_id
    AND sr_items.item_id == wr_items.item_id
ORDER BY
    sr_items.item_id,
    sr_item_qty
LIMIT 100;
