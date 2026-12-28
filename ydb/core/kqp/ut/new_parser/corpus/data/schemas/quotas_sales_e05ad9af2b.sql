CREATE TABLE `/Root/quotas` (
    `region_id` Int64 NOT NULL,
    `threshold` Int64 NOT NULL,
    PRIMARY KEY (`region_id`)
);

CREATE TABLE `/Root/sales` (
    `region_id` Int64 NOT NULL,
    `amount` Int64 NOT NULL,
    PRIMARY KEY (`region_id`)
);
