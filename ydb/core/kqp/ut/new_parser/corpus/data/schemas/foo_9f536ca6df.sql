CREATE TABLE `/Root/foo` (
    `id` Int64 NOT NULL,
    `dt` Date,
    `dt32` Date32,
    `dtm` Datetime,
    `dtm64` Datetime64,
    `ts` Timestamp,
    `ts64` Timestamp64,
    `inter64` Interval64,
    PRIMARY KEY (`id`)
) WITH (STORE = COLUMN);
