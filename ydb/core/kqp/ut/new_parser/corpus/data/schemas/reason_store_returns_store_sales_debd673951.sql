CREATE TABLE `/Root/test/ds/reason` (
    `r_reason_sk` Int64 NOT NULL,
    `r_reason_id` Utf8 NOT NULL,
    `r_reason_desc` Utf8,
    PRIMARY KEY (`r_reason_sk`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/test/ds/store_returns` (
    `sr_returned_date_sk` Int64,
    `sr_return_time_sk` Int64,
    `sr_item_sk` Int64 NOT NULL,
    `sr_customer_sk` Int64,
    `sr_cdemo_sk` Int64,
    `sr_hdemo_sk` Int64,
    `sr_addr_sk` Int64,
    `sr_store_sk` Int64,
    `sr_reason_sk` Int64,
    `sr_ticket_number` Int64 NOT NULL,
    `sr_return_quantity` Int64,
    `sr_return_amt` Decimal(7,2),
    `sr_return_tax` Decimal(7,2),
    `sr_return_amt_inc_tax` Decimal(7,2),
    `sr_fee` Decimal(7,2),
    `sr_return_ship_cost` Decimal(15,2),
    `sr_refunded_cash` Decimal(7,2),
    `sr_reversed_charge` Decimal(7,2),
    `sr_store_credit` Decimal(7,2),
    `sr_net_loss` Decimal(7,2),
    PRIMARY KEY (`sr_item_sk`, `sr_ticket_number`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/test/ds/store_sales` (
    `ss_sold_date_sk` Int64,
    `ss_sold_time_sk` Int64,
    `ss_item_sk` Int64 NOT NULL,
    `ss_customer_sk` Int64,
    `ss_cdemo_sk` Int64,
    `ss_hdemo_sk` Int64,
    `ss_addr_sk` Int64,
    `ss_store_sk` Int64,
    `ss_promo_sk` Int64,
    `ss_ticket_number` Int64 NOT NULL,
    `ss_quantity` Int64,
    `ss_wholesale_cost` Decimal(7,2),
    `ss_list_price` Decimal(7,2),
    `ss_sales_price` Decimal(7,2),
    `ss_ext_discount_amt` Decimal(7,2),
    `ss_ext_sales_price` Decimal(7,2),
    `ss_ext_wholesale_cost` Decimal(7,2),
    `ss_ext_list_price` Decimal(7,2),
    `ss_ext_tax` Decimal(7,2),
    `ss_coupon_amt` Decimal(7,2),
    `ss_net_paid` Decimal(7,2),
    `ss_net_paid_inc_tax` Decimal(7,2),
    `ss_net_profit` Decimal(7,2),
    PRIMARY KEY (`ss_item_sk`, `ss_ticket_number`)
) WITH (STORE = COLUMN);
