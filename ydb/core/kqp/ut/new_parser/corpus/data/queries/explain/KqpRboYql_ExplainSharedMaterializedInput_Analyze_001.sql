$q = SELECT a, CAST(RandomUuid(a) AS Utf8) AS value FROM `/Root/t1`;
SELECT * FROM $q ORDER BY a;
SELECT * FROM $q ORDER BY a;
