PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE NOT JSON_EXISTS(jd, "$.x") ORDER BY id;
