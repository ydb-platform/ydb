CREATE TABLE `/Root/dim` (
    `a` Int64 NOT NULL,
    `d` Int64 NOT NULL,
    PRIMARY KEY (`a`)
);

CREATE TABLE `/Root/t` (
    `a` Int64 NOT NULL,
    `b` Int64 NOT NULL,
    `c` Int64 NOT NULL,
    PRIMARY KEY (`a`, `b`)
);
