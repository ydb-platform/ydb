PRAGMA YqlSelect = 'force';
PRAGMA ydb.HashJoinMode = 'grace';

SELECT l.id, r.id
FROM `/Root/t1` AS l
LEFT JOIN `/Root/t2` AS r
    ON l.id = r.id AND r.value NOT LIKE '%x%y%'
ORDER BY l.id;
