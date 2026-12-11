CREATE TABLE `/Root/GlobalKeyToRows` (
    `globalKey` Uint64 NOT NULL,
    `rowKey` Uint64 NOT NULL,
    PRIMARY KEY (`globalKey`, `rowKey`)
);

CREATE TABLE `/Root/Rows` (
    `rowKey` Uint64 NOT NULL,
    `v1` Uint64 NOT NULL,
    `v2` Uint64 NOT NULL,
    PRIMARY KEY (`rowKey`),
    INDEX `idx_2` GLOBAL ON (`v2`)
);
