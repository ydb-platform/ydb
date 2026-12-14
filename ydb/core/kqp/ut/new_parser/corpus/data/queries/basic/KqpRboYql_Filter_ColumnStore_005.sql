PRAGMA YqlSelect = 'force';
SELECT id, b FROM `/Root/foo` WHERE b in [1, 2] order by b;
