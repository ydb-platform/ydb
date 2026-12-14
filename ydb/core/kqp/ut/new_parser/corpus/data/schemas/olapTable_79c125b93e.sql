CREATE TABLE `/Root/olapTable` (
    `k` Uint32 NOT NULL,
    `v` JsonDocument NOT NULL,
    PRIMARY KEY (`k`)
) WITH (STORE = COLUMN);
