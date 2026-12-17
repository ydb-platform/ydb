CREATE TABLE `/Root/t1` (
    `a` Int32,
    `b` Int32,
    `c` Int32,
    `d` String,
    `e` Int32,
    `f` Int64,
    PRIMARY KEY (`a`)
);

CREATE TABLE `/Root/t2` (
    `a` Int32,
    `b` String,
    `c` String,
    PRIMARY KEY (`a`)
);

CREATE TABLE `/Root/t3` (
    `a` Int32,
    `b` String,
    `c` String,
    `d` Int32,
    `e` Int32,
    PRIMARY KEY (`a`, `b`)
);

CREATE TABLE `/Root/t4` (
    `a` Int32,
    `b` String,
    PRIMARY KEY (`a`)
);
