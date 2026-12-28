CREATE TABLE `/Root/SecondaryKeys` (
    `Key` Serial NOT NULL,
    `Fk` Int32,
    `Value` String,
    PRIMARY KEY (`Key`),
    INDEX `Index` GLOBAL ON (`Fk`)
);
