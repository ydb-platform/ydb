PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE str NOT ILIKE '%FOO%' ORDER BY id;
