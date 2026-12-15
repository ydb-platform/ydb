CREATE TABLE `/Root/t` (
    id BigSerial NOT NULL,
    value String,
    INDEX by_value GLOBAL ON (value),
    PRIMARY KEY(id)
);
