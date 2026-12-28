SELECT id FROM `/Root/foo` WHERE CAST(JSON_VALUE(jd, "$.n") AS Int32) > 1 ORDER BY id;
