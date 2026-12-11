DECLARE $lo AS Int64;
DECLARE $hi AS Int64;
SELECT a, s FROM `/Root/t1` WHERE a >= $lo AND a < $hi ORDER BY a, s;
