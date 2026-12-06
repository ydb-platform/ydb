PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/t` WHERE u ILIKE '%abc%' AND i32 = 1 ORDER BY id;
