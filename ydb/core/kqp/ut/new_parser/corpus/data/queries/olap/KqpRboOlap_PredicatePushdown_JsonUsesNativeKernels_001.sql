SELECT id FROM `/Root/foo` WHERE JSON_VALUE(jd, "$.x") = "v" OR JSON_EXISTS(jd, "$.y") ORDER BY id;
