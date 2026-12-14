CREATE TABLE `/Root/test/ds/household_demographics` (
    `hd_demo_sk` Int64 NOT NULL,
    `hd_income_band_sk` Int64,
    `hd_buy_potential` Utf8,
    `hd_dep_count` Int64,
    `hd_vehicle_count` Int64,
    PRIMARY KEY (`hd_demo_sk`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/test/ds/time_dim` (
    `t_time_sk` Int64 NOT NULL,
    `t_time_id` Utf8 NOT NULL,
    `t_time` Int64,
    `t_hour` Int64,
    `t_minute` Int64,
    `t_second` Int64,
    `t_am_pm` Utf8,
    `t_shift` Utf8,
    `t_sub_shift` Utf8,
    `t_meal_time` Utf8,
    PRIMARY KEY (`t_time_sk`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/test/ds/web_page` (
    `wp_web_page_sk` Int64 NOT NULL,
    `wp_web_page_id` Utf8 NOT NULL,
    `wp_rec_start_date` Date,
    `wp_rec_end_date` Date,
    `wp_creation_date_sk` Int64,
    `wp_access_date_sk` Int64,
    `wp_autogen_flag` Utf8,
    `wp_customer_sk` Int64,
    `wp_url` Utf8,
    `wp_type` Utf8,
    `wp_char_count` Int64,
    `wp_link_count` Int64,
    `wp_image_count` Int64,
    `wp_max_ad_count` Int64,
    PRIMARY KEY (`wp_web_page_sk`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/test/ds/web_sales` (
    `ws_sold_date_sk` Int64,
    `ws_sold_time_sk` Int64,
    `ws_ship_date_sk` Int64,
    `ws_item_sk` Int64 NOT NULL,
    `ws_bill_customer_sk` Int64,
    `ws_bill_cdemo_sk` Int64,
    `ws_bill_hdemo_sk` Int64,
    `ws_bill_addr_sk` Int64,
    `ws_ship_customer_sk` Int64,
    `ws_ship_cdemo_sk` Int64,
    `ws_ship_hdemo_sk` Int64,
    `ws_ship_addr_sk` Int64,
    `ws_web_page_sk` Int64,
    `ws_web_site_sk` Int64,
    `ws_ship_mode_sk` Int64,
    `ws_warehouse_sk` Int64,
    `ws_promo_sk` Int64,
    `ws_order_number` Int64 NOT NULL,
    `ws_quantity` Int64,
    `ws_wholesale_cost` Decimal(7,2),
    `ws_list_price` Decimal(7,2),
    `ws_sales_price` Decimal(7,2),
    `ws_ext_discount_amt` Decimal(7,2),
    `ws_ext_sales_price` Decimal(7,2),
    `ws_ext_wholesale_cost` Decimal(7,2),
    `ws_ext_list_price` Decimal(7,2),
    `ws_ext_tax` Decimal(7,2),
    `ws_coupon_amt` Decimal(7,2),
    `ws_ext_ship_cost` Decimal(7,2),
    `ws_net_paid` Decimal(7,2),
    `ws_net_paid_inc_tax` Decimal(7,2),
    `ws_net_paid_inc_ship` Decimal(7,2),
    `ws_net_paid_inc_ship_tax` Decimal(7,2),
    `ws_net_profit` Decimal(7,2),
    PRIMARY KEY (`ws_item_sk`, `ws_order_number`)
) WITH (STORE = COLUMN);
