CREATE TABLE `/Root/Table` (
    `Key` Int32,
    `SubKey1` Int32,
    `SubKey2` String,
    `Value1` String,
    `Value2` String,
    PRIMARY KEY (`Key`, `SubKey1`, `SubKey2`),
    INDEX `Index12` GLOBAL ON (`SubKey1`, `SubKey2`),
    INDEX `Index21` GLOBAL ON (`SubKey2`, `Value1`),
    INDEX `Index212` GLOBAL ON (`SubKey2`) COVER (`Value2`)
);
