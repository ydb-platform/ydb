PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE i32 > 1 AND s = 'a' ORDER BY id;
