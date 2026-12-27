CREATE TABLE `/Root/t1` (
    `id` Int64 NOT NULL,
    `c` Int32,
    `k` Int64,
    `v` Int64,
    PRIMARY KEY (`id`),
    INDEX `idx_c` GLOBAL ON (`c`) COVER (`k`, `v`),
    INDEX `idx_c_k` GLOBAL ON (`c`, `k`)
);

CREATE TABLE `/Root/t2` (
    `k` Int64 NOT NULL,
    `c` Int32,
    PRIMARY KEY (`k`)
);
