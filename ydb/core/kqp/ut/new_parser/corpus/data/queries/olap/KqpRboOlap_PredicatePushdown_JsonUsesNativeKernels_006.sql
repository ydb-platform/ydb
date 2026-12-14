SELECT id FROM `/Root/foo` WHERE JSON_VALUE(jd, "$.x" RETURNING Utf8) = "v" ORDER BY id;
