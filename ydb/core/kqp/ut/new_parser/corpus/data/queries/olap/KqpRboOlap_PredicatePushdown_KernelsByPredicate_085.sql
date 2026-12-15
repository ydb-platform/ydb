SELECT id FROM `/Root/t` WHERE JSON_VALUE(jd, "$.a[0].b") != "v" ORDER BY id;
