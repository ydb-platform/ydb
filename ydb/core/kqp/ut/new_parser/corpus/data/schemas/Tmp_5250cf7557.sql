CREATE TABLE `/Root/Tmp` (
    `Key1` Uint32,
    `Key2` String,
    `Value` String,
    PRIMARY KEY (`Key1`, `Key2`),
    INDEX `Index` GLOBAL ON (`Value`, `Key1`)
);
