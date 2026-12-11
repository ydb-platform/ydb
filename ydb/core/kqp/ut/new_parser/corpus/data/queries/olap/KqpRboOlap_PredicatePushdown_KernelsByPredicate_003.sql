PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE JSON_VALUE(jd, "$.x") = "v" OR JSON_EXISTS(jd, "$.y") ORDER BY id;
