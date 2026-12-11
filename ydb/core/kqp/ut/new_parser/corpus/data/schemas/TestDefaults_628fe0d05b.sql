CREATE TABLE `/Root/TestDefaults` (
    `Key` Int32,
    `Fk` Int32,
    `Value` String DEFAULT String("default_value"),
    PRIMARY KEY (`Key`),
    INDEX `IdxFk` GLOBAL ON (`Fk`)
);
