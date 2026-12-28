CREATE TABLE `/Root/SecondaryWithDataColumns` (
    `Key` String,
    `Index2` String,
    `Value` String,
    `ExtPayload` String,
    PRIMARY KEY (`Key`),
    INDEX `Index` GLOBAL ON (`Index2`) COVER (`Value`)
);
