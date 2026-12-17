SELECT a, b FROM `/Root/t1` WHERE coalesce(b, 11) < 10 order by a;
