PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE s NOT ILIKE '%abc%' ORDER BY id;
