CREATE TABLE `/Root/Table` (
    `Key` Int32,
    `SubKey1` Int32,
    `SubKey2` String,
    `Value1` String,
    `Value2` String,
    PRIMARY KEY (`Key`, `SubKey1`, `SubKey2`),
    INDEX `Index1_12` GLOBAL ON (`SubKey1`, `SubKey2`),
    INDEX `Index1_21` GLOBAL ON (`SubKey2`, `Value1`),
    INDEX `Index1_212` GLOBAL ON (`SubKey2`) COVER (`Value2`)
);

CREATE TABLE `/Root/Table2` (
    `Key` Int32,
    `SubKey1` Int32,
    `SubKey2` String,
    `Value1` String,
    `Value2` String,
    PRIMARY KEY (`Key`, `SubKey1`, `SubKey2`),
    INDEX `Index2_12` GLOBAL ON (`SubKey1`, `SubKey2`),
    INDEX `Index2_21` GLOBAL ON (`SubKey2`, `Value1`),
    INDEX `Index2_212` GLOBAL ON (`SubKey2`) COVER (`Value2`)
);
