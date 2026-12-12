DECLARE $a AS Int64;
DECLARE $s AS String;
SELECT a, s, v FROM `/Root/t1` WHERE a = $a AND s = $s;
