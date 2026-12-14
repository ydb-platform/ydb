PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE i32 = 1 OR u = 'a'u ORDER BY id;
