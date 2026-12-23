CREATE TABLE `/Root/TestReplace` (
    `Key` Int32,
    `Fk` Int32 DEFAULT Int32("99"),
    `Value` String,
    PRIMARY KEY (`Key`),
    INDEX `IdxFk` GLOBAL ON (`Fk`)
);
