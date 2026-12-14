PRAGMA YqlSelect = 'force';
PRAGMA ydb.OptimizerHints =
'
    Rows(R # 20e8)
    Rows(T # 777)
    Rows(S # 30e8)
    Rows(R T # 1)
    Rows(R S # 10e8)
';
SELECT * FROM
    `/Root/R` AS R INNER JOIN `/Root/S` AS S on R.id = S.id
        INNER JOIN `/Root/T` AS T on R.id = T.id;
