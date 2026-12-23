CREATE TABLE `/Root/t1` (
    `id` Int64 NOT NULL,
    `c` Int32,
    `x` Int32,
    `v` Int64,
    PRIMARY KEY (`id`),
    INDEX `idx_c_x` GLOBAL ON (`c`, `x`) COVER (`v`)
);

CREATE TABLE `/Root/t2` (
    `id` Int64 NOT NULL,
    PRIMARY KEY (`id`)
);
