PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE s ILIKE '%abc%' ORDER BY id;
