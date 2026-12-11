CREATE TABLE `/Root/EffectsIndex` (
    `Key` Uint64,
    `Value` String,
    `Payload` String,
    PRIMARY KEY (`Key`),
    INDEX `ByValue` GLOBAL ON (`Value`)
);
