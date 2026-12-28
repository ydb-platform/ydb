CREATE TABLE `/Root/t1` (
    `a` Int64,
    PRIMARY KEY (`a`)
);

CREATE TABLE `/Root/t2` (
    `a` Int64,
    `b` Int64,
    `c` Int32,
    PRIMARY KEY (`a`),
    INDEX `idx_c_b` GLOBAL ON (`c`, `b`)
);
