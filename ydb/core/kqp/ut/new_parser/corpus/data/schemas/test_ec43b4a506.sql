CREATE TABLE `/Root/test` (
    `D` Utf8 NOT NULL,
    `S` Utf8 NOT NULL,
    `V` Utf8,
    PRIMARY KEY (`D`, `S`)
) WITH (STORE = COLUMN);
