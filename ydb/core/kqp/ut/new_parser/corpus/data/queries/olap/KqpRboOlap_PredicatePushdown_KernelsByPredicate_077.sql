PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE LENGTH(JSON_VALUE(j, "$.x")) > 1 ORDER BY id;
