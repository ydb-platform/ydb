PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE JSON_VALUE(jd, "$.x") LIKE "%v%" ORDER BY id;
