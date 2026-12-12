CREATE TABLE `/Root/t1` (
    `id` Int64 NOT NULL,
    `c` Int32,
    `v` Int64,
    PRIMARY KEY (`id`),
    INDEX `idx_c_id` GLOBAL ON (`c`, `id`)
);

CREATE TABLE `/Root/t2` (
    `id` Int64 NOT NULL,
    PRIMARY KEY (`id`)
);
