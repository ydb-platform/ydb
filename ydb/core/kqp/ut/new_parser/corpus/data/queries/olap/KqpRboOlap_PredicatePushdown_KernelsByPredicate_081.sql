PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = 'true'; SELECT id FROM `/Root/t` WHERE s ILIKE '%abc%' ORDER BY id;
