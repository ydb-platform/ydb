CREATE TABLE `/Root/_temp/_pool_249` (
    `_q_000_f_000_type` String,
    `_q_000_f_000_rtref` String,
    `_q_000_f_000_rrref` String,
    `_ydb_pk` Int64 NOT NULL,
    PRIMARY KEY (`_ydb_pk`)
);

CREATE TABLE `/Root/_temp/_pool_252` (
    `_q_000_f_000` Decimal(10,0),
    `_q_000_f_001rref` String,
    `_q_000_f_002rref` String,
    `_q_000_f_003rref` String,
    `_q_000_f_004rref` String,
    `_q_000_f_005` Decimal(15,3),
    `_q_000_f_006` Decimal(31,18),
    `_ydb_pk` Int64 NOT NULL,
    PRIMARY KEY (`_ydb_pk`)
);

CREATE TABLE `/Root/_temp/_pool_256` (
    `_q_000_f_000rref` String,
    `_ydb_pk` Int64 NOT NULL,
    PRIMARY KEY (`_ydb_pk`)
);

CREATE TABLE `/Root/public/_accumrg28120` (
    `_period` Timestamp64 NOT NULL,
    `_recordertref` String NOT NULL,
    `_recorderrref` String NOT NULL,
    `_lineno` Decimal(9,0) NOT NULL,
    `_active` Bool NOT NULL,
    `_recordkind` Decimal(1,0) NOT NULL,
    `_fld28121rref` String NOT NULL,
    `_fld28122rref` String NOT NULL,
    `_fld28123rref` String NOT NULL,
    `_fld28124rref` String NOT NULL,
    `_fld28125` Decimal(15,3) NOT NULL,
    `_fld28126` Decimal(15,2) NOT NULL,
    `_fld28127_type` String NOT NULL,
    `_fld28127_rtref` String NOT NULL,
    `_fld28127_rrref` String NOT NULL,
    `_fld28128_type` String NOT NULL,
    `_fld28128_rtref` String NOT NULL,
    `_fld28128_rrref` String NOT NULL,
    `_fld28129rref` String NOT NULL,
    `_fld28130rref` String NOT NULL,
    `_fld28131rref` String NOT NULL,
    `_ydb_pk` Int64 NOT NULL,
    PRIMARY KEY (`_ydb_pk`)
);
