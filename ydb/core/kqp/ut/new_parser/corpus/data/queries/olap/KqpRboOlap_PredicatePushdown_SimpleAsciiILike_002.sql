PRAGMA OptimizeSimpleILike;
PRAGMA AnsiLike;
SELECT id FROM `/Root/foo` WHERE
str ILIKE 'Hello%'
