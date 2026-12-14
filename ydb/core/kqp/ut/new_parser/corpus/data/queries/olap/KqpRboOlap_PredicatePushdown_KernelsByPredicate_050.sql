PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE JSON_VALUE(jd, "$.x") ILIKE '%abc%' ORDER BY id;
