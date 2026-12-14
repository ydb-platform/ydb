CREATE TABLE `/Root/items` (
    `order_id` Int64 NOT NULL,
    `line_id` Int64 NOT NULL,
    `sup_id` Int64 NOT NULL,
    `late` Int64 NOT NULL,
    PRIMARY KEY (`order_id`, `line_id`)
) WITH (STORE = COLUMN);
