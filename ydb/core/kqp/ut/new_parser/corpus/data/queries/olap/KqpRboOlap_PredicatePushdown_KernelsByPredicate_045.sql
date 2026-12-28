PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = 'true'; SELECT id FROM `/Root/t` WHERE u ILIKE '%abc%' ORDER BY id;
