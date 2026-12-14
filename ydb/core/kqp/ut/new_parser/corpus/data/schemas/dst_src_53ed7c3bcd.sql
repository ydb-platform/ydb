CREATE TABLE `/Root/dst` (
    `_q_000_f_000_type` String,
    `_q_000_f_000_rtref` String,
    `_q_000_f_000_rrref` String,
    `_q_000_f_001_type` String,
    `_q_000_f_001_rtref` String,
    `_q_000_f_001_rrref` String,
    `_q_000_f_002` Decimal(35,4),
    `_ydb_pk` Utf8 NOT NULL,
    PRIMARY KEY (`_ydb_pk`)
);

CREATE TABLE `/Root/src` (
    `_q_000_f_000_type` String,
    `_q_000_f_000_rtref` String,
    `_q_000_f_000_rrref` String,
    `_q_000_f_001_type` String,
    `_q_000_f_001_rtref` String,
    `_q_000_f_001_rrref` String,
    `_q_000_f_002` String,
    `_ydb_pk` String NOT NULL,
    PRIMARY KEY (`_ydb_pk`)
);
