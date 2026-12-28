PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/t` WHERE JSON_VALUE(jd, "$.x") ILIKE '%abc%' ORDER BY id;
