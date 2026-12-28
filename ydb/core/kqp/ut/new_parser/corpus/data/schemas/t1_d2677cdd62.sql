CREATE TABLE `/Root/t1` (
    `a` Uint64 NOT NULL,
    `b` Uint32 NOT NULL,
    `c` Timestamp NOT NULL,
    `d` Utf8,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
