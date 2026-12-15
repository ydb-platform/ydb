PRAGMA ydb.CostBasedOptimizationLevel = "4";
PRAGMA ydb.OptShuffleElimination = "true";

DECLARE $const_0 AS String;
DECLARE $const_1 AS String;
DECLARE $const_2 AS Timestamp64;
DECLARE $const_3 AS Timestamp64;
DECLARE $const_4 AS Decimal(1, 0);

SELECT
    `s2`.`__ydb_1_7`,
    `s2`.`__ydb_1_8`,
    `s2`.`__ydb_1_9`,
    `s2`.`__ydb_1_10`,
    `s2`.`__ydb_1_13`,
    `s2`.`__ydb_1_14`,
    `s2`.`__ydb_1_15`,
    `t4`.`_q_000_f_000`,
    `s2`.`__ydb_1_16`,
    `s2`.`__ydb_1_17`,
    `s2`.`__ydb_1_18`,
    `s2`.`__ydb_1_19`,
    `s2`.`__ydb_1_20`,
    `s2`.`__ydb_1_21`,
    `s2`.`__ydb_6_1`,
    `s2`.`__ydb_1_12`
FROM `/Root/_temp/_pool_252` AS `t4`
RIGHT JOIN (
    SELECT
        `s1`.`__ydb_1_7` AS `__ydb_1_7`,
        `s1`.`__ydb_1_8` AS `__ydb_1_8`,
        `s1`.`__ydb_1_9` AS `__ydb_1_9`,
        `s1`.`__ydb_1_10` AS `__ydb_1_10`,
        `s1`.`__ydb_1_13` AS `__ydb_1_13`,
        `s1`.`__ydb_1_14` AS `__ydb_1_14`,
        `s1`.`__ydb_1_15` AS `__ydb_1_15`,
        `s1`.`__ydb_1_16` AS `__ydb_1_16`,
        `s1`.`__ydb_1_17` AS `__ydb_1_17`,
        `s1`.`__ydb_1_18` AS `__ydb_1_18`,
        `s1`.`__ydb_1_19` AS `__ydb_1_19`,
        `s1`.`__ydb_1_20` AS `__ydb_1_20`,
        `s1`.`__ydb_1_21` AS `__ydb_1_21`,
        `s1`.`__ydb_1_12` AS `__ydb_1_12`,
        `s1`.`__ydb_6_1` AS `__ydb_6_1`
    FROM `/Root/_temp/_pool_256` AS `t2`
    INNER JOIN (
        SELECT
            `t1`.`_fld28121rref` AS `__ydb_1_7`,
            `t1`.`_fld28122rref` AS `__ydb_1_8`,
            `t1`.`_fld28123rref` AS `__ydb_1_9`,
            `t1`.`_fld28124rref` AS `__ydb_1_10`,
            `t1`.`_fld28127_type` AS `__ydb_1_13`,
            `t1`.`_fld28127_rtref` AS `__ydb_1_14`,
            `t1`.`_fld28127_rrref` AS `__ydb_1_15`,
            `t1`.`_fld28128_type` AS `__ydb_1_16`,
            `t1`.`_fld28128_rtref` AS `__ydb_1_17`,
            `t1`.`_fld28128_rrref` AS `__ydb_1_18`,
            `t1`.`_fld28129rref` AS `__ydb_1_19`,
            `t1`.`_fld28130rref` AS `__ydb_1_20`,
            `t1`.`_fld28131rref` AS `__ydb_1_21`,
            `t1`.`_fld28126` AS `__ydb_1_12`,
            `t6`.`__ydb_6_1` AS `__ydb_6_1`
        FROM `/Root/public/_accumrg28120` AS `t1`
        LEFT JOIN (
            SELECT
                `t1`.`_ydb_pk` AS `__ydb_pk_0`,
                `t6`.`_q_000_f_000` AS `__ydb_6_1`,
                `t6`.`_q_000_f_001rref` AS `__ydb_6_2`,
                `t6`.`_q_000_f_002rref` AS `__ydb_6_3`,
                `t6`.`_q_000_f_003rref` AS `__ydb_6_4`,
                `t6`.`_q_000_f_004rref` AS `__ydb_6_5`,
                `t6`.`_ydb_pk` AS `_ydb_pk`
            FROM `/Root/public/_accumrg28120` AS `t1`
            INNER JOIN `/Root/_temp/_pool_252` AS `t6`
                ON ((`t6`.`_q_000_f_001rref` = `t1`.`_fld28128_rrref`))
                AND ((`t6`.`_q_000_f_002rref` = `t1`.`_fld28129rref`))
                AND ((`t6`.`_q_000_f_003rref` = `t1`.`_fld28130rref`))
                AND ((`t6`.`_q_000_f_004rref` = `t1`.`_fld28131rref`))
            WHERE (($const_0 = `t1`.`_fld28128_type`))
                AND (($const_1 = `t1`.`_fld28128_rtref`))
        ) AS `t6`
            ON (`t1`.`_ydb_pk` = `t6`.`__ydb_pk_0`)
        LEFT ONLY JOIN `/Root/_temp/_pool_249` AS `t8`
            ON ((`t1`.`_fld28127_type` = `t8`.`_q_000_f_000_type`))
            AND ((`t1`.`_fld28127_rtref` = `t8`.`_q_000_f_000_rtref`))
            AND ((`t1`.`_fld28127_rrref` = `t8`.`_q_000_f_000_rrref`))
        WHERE ((`t1`.`_period` >= $const_2))
            AND ((`t1`.`_period` <= $const_3))
            AND (`t1`.`_active`)
            AND ((`t1`.`_recordkind` = $const_4))
    ) AS `s1`
        ON ((`s1`.`__ydb_1_7` = `t2`.`_q_000_f_000rref`))
) AS `s2`
    ON ((`t4`.`_q_000_f_001rref` = `s2`.`__ydb_1_7`))
    AND ((`t4`.`_q_000_f_002rref` = `s2`.`__ydb_1_8`))
    AND ((`t4`.`_q_000_f_003rref` = `s2`.`__ydb_1_9`))
    AND ((`t4`.`_q_000_f_004rref` = `s2`.`__ydb_1_10`))
