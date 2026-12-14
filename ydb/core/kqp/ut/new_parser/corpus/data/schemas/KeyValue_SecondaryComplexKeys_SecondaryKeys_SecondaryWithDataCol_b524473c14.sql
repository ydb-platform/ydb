CREATE TABLE `/Root/KeyValue` (
    `Key` Uint64,
    `Value` String,
    PRIMARY KEY (`Key`)
);

CREATE TABLE `/Root/SecondaryComplexKeys` (
    `Key` Int32,
    `Fk1` Int32,
    `Fk2` String,
    `Value` String,
    PRIMARY KEY (`Key`),
    INDEX `Index` GLOBAL ON (`Fk1`, `Fk2`)
);

CREATE TABLE `/Root/SecondaryKeys` (
    `Key` Int32,
    `Fk` Int32,
    `Value` String,
    PRIMARY KEY (`Key`),
    INDEX `Index` GLOBAL ON (`Fk`)
);

CREATE TABLE `/Root/SecondaryWithDataColumns` (
    `Key` String,
    `Index2` String,
    `Value` String,
    `ExtPayload` String,
    PRIMARY KEY (`Key`),
    INDEX `Index` GLOBAL ON (`Index2`) COVER (`Value`)
);

CREATE TABLE `/Root/Test` (
    `Group` Uint32,
    `Name` String,
    `Amount` Uint64,
    `Comment` String,
    PRIMARY KEY (`Group`, `Name`)
);
