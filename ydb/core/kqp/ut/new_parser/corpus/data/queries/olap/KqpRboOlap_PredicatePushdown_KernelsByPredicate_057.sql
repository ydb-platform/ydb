PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/t` WHERE s NOT ILIKE '%abc%' ORDER BY id;
