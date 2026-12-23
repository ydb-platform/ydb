CREATE TABLE `/Root/foo_unresolvable_distinct` (
    `a` Int64 NOT NULL,
    `b` Int32,
    PRIMARY KEY (`a`)
) WITH (STORE = COLUMN);
