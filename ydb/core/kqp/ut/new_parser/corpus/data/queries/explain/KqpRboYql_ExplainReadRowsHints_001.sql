PRAGMA YqlSelect = 'force';
PRAGMA ydb.OptimizerHints = '
    Rows(left_alias # 123)
    Rows(t2 # 456)
';
select left_alias.a, right_alias.b
from `/Root/t1` as left_alias
inner join `/Root/t2` as right_alias on left_alias.a = right_alias.b;
