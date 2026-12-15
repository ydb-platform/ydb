PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE s = 'a' XOR i32 = 2 ORDER BY id;
