PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE CAST(JSON_VALUE(jd, "$.n") AS Int32) > 1 ORDER BY id;
