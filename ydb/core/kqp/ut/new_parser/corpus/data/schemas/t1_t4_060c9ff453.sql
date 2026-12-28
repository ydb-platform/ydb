CREATE TABLE `/Root/t1` (
    `a` Int64,
    PRIMARY KEY (`a`)
);

CREATE TABLE `/Root/t4` (
    `a` Int64,
    `b` Int64,
    `c` Int32,
    `d` Int32,
    PRIMARY KEY (`a`),
    INDEX `idx_c_b` GLOBAL ON (`c`, `b`) COVER (`d`),
    INDEX `idx_c_d` GLOBAL ON (`c`, `d`)
);
