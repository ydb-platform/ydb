PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = 'true'; SELECT id FROM `/Root/foo` WHERE u_str ILIKE '%FOO%' ORDER BY id;
