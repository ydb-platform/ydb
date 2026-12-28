CREATE TABLE `/Root/SecondaryComplexKeys` (
    `Key` Int32,
    `Fk1` Int32,
    `Fk2` String,
    `Value` String,
    PRIMARY KEY (`Key`),
    INDEX `Index` GLOBAL ON (`Fk1`, `Fk2`)
);
