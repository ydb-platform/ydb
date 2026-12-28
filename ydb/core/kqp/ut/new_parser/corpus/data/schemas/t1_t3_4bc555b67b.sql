CREATE TABLE `/Root/t1` (
    `a` Int64,
    PRIMARY KEY (`a`)
);

CREATE TABLE `/Root/t3` (
    `a` Int64,
    `b` Int64,
    `c` Int32,
    PRIMARY KEY (`a`),
    INDEX `idx_c` GLOBAL ON (`c`) COVER (`b`),
    INDEX `idx_c_b` GLOBAL ON (`c`, `b`)
);
