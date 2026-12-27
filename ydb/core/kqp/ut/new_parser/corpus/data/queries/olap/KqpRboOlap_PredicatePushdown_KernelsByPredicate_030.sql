PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE u ILIKE '%abc%' AND i32 = 1 ORDER BY id;
