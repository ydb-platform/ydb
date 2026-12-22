PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE JSON_VALUE(j, "$.x") = "v" ORDER BY id;
