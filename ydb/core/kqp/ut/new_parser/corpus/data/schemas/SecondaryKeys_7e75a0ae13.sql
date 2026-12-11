CREATE TABLE `/Root/SecondaryKeys` (
    `Key` Int32,
    `Fk` Int32,
    `Value` String,
    PRIMARY KEY (`Key`),
    INDEX `Index` GLOBAL ON (`Fk`)
);
