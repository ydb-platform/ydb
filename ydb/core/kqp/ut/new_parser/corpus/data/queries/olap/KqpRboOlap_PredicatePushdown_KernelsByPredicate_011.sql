PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE COALESCE(JSON_VALUE(jd, "$.x"), "d") = "v" ORDER BY id;
