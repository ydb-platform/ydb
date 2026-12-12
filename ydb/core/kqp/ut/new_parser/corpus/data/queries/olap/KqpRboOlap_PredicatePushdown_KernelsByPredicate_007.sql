PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE i32 IN (1, 2, 3) ORDER BY id;
