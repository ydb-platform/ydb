SELECT id FROM `/Root/t` WHERE JSON_VALUE(jd, "$.\"a.b\"") = "v" ORDER BY id;
