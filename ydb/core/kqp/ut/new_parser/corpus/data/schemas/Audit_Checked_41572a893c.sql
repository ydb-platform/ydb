CREATE TABLE `/Root/Audit` (
    `Key` Uint64 NOT NULL,
    PRIMARY KEY (`Key`)
);

CREATE TABLE `/Root/Checked` (
    `Key` Uint64 NOT NULL,
    `A` pgint2 NOT NULL,
    `B` pgint2 NOT NULL,
    PRIMARY KEY (`Key`)
);
