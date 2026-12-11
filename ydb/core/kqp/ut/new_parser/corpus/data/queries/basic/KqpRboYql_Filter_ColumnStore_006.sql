PRAGMA YqlSelect = 'force';
SELECT id, b FROM `/Root/foo` WHERE b not in [1, 2] order by b;
