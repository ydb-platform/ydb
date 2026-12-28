CREATE TABLE `/Root/test/ds/customer` (
    `c_customer_sk` Int64 NOT NULL,
    `c_customer_id` Utf8 NOT NULL,
    `c_current_cdemo_sk` Int64,
    `c_current_hdemo_sk` Int64,
    `c_current_addr_sk` Int64,
    `c_first_shipto_date_sk` Int64,
    `c_first_sales_date_sk` Int64,
    `c_salutation` Utf8,
    `c_first_name` Utf8,
    `c_last_name` Utf8,
    `c_preferred_cust_flag` Utf8,
    `c_birth_day` Int64,
    `c_birth_month` Int64,
    `c_birth_year` Int64,
    `c_birth_country` Utf8,
    `c_login` Utf8,
    `c_email_address` Utf8,
    `c_last_review_date` Utf8,
    PRIMARY KEY (`c_customer_sk`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/test/ds/customer_address` (
    `ca_address_sk` Int64 NOT NULL,
    `ca_address_id` Utf8 NOT NULL,
    `ca_street_number` Utf8,
    `ca_street_name` Utf8,
    `ca_street_type` Utf8,
    `ca_suite_number` Utf8,
    `ca_city` Utf8,
    `ca_county` Utf8,
    `ca_state` Utf8,
    `ca_zip` Utf8,
    `ca_country` Utf8,
    `ca_gmt_offset` Decimal(5,2),
    `ca_location_type` Utf8,
    PRIMARY KEY (`ca_address_sk`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/test/ds/customer_demographics` (
    `cd_demo_sk` Int64 NOT NULL,
    `cd_gender` Utf8,
    `cd_marital_status` Utf8,
    `cd_education_status` Utf8,
    `cd_purchase_estimate` Int64,
    `cd_credit_rating` Utf8,
    `cd_dep_count` Int64,
    `cd_dep_employed_count` Int64,
    `cd_dep_college_count` Int64,
    PRIMARY KEY (`cd_demo_sk`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/test/ds/household_demographics` (
    `hd_demo_sk` Int64 NOT NULL,
    `hd_income_band_sk` Int64,
    `hd_buy_potential` Utf8,
    `hd_dep_count` Int64,
    `hd_vehicle_count` Int64,
    PRIMARY KEY (`hd_demo_sk`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/test/ds/income_band` (
    `ib_income_band_sk` Int64 NOT NULL,
    `ib_lower_bound` Int64,
    `ib_upper_bound` Int64,
    PRIMARY KEY (`ib_income_band_sk`)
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
