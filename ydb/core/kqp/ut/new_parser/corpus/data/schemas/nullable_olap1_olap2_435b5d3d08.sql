CREATE TABLE `/Root/nullable` (
    `a` Int64 NOT NULL,
    `b` Int64,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/olap1` (
    `a` Int64 NOT NULL,
    `b` Int64 NOT NULL,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);

CREATE TABLE `/Root/olap2` (
    `a` Int64 NOT NULL,
    `b` Int64 NOT NULL,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
