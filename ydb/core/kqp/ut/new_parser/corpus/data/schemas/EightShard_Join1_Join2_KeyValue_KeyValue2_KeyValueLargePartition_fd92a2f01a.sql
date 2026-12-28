CREATE TABLE `/Root/EightShard` (
    `Key` Uint64,
    `Text` String,
    `Data` Int32,
    PRIMARY KEY (`Key`)
);

CREATE TABLE `/Root/Join1` (
    `Key` Int32,
    `Fk21` Uint32,
    `Fk22` String,
    `Value` String,
    PRIMARY KEY (`Key`)
);

CREATE TABLE `/Root/Join2` (
    `Key1` Uint32,
    `Key2` String,
    `Name` String,
    `Value2` String,
    PRIMARY KEY (`Key1`, `Key2`)
);

CREATE TABLE `/Root/KeyValue` (
    `Key` Uint64,
    `Value` String,
    PRIMARY KEY (`Key`)
);

CREATE TABLE `/Root/KeyValue2` (
    `Key` String,
    `Value` String,
    PRIMARY KEY (`Key`)
);

CREATE TABLE `/Root/KeyValueLargePartition` (
    `Key` Uint64,
    `Value` String,
    PRIMARY KEY (`Key`)
);

CREATE TABLE `/Root/Logs` (
    `App` Utf8,
    `Message` Utf8,
    `Ts` Int64,
    `Host` Utf8,
    PRIMARY KEY (`App`, `Ts`, `Host`)
);

CREATE TABLE `/Root/ReorderKey` (
    `Col1` Uint32,
    `Col2` Uint64,
    `Col3` Int64,
    `Col4` Int64,
    PRIMARY KEY (`Col2`, `Col1`, `Col3`)
);

CREATE TABLE `/Root/ReorderOptionalKey` (
    `k1` Uint64 NOT NULL,
    `k2` Uint64,
    `v1` Uint64,
    `v2` String,
    `id` Int64,
    PRIMARY KEY (`k2`, `k1`)
);

CREATE TABLE `/Root/Test` (
    `Group` Uint32,
    `Name` String,
    `Amount` Uint64,
    `Comment` String,
    PRIMARY KEY (`Group`, `Name`)
);

CREATE TABLE `/Root/TwoShard` (
    `Key` Uint32,
    `Value1` String,
    `Value2` Int32,
    PRIMARY KEY (`Key`)
);
