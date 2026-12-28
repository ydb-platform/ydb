SELECT id FROM `/Root/foo` WHERE NOT JSON_EXISTS(jd, "$.x") ORDER BY id;
