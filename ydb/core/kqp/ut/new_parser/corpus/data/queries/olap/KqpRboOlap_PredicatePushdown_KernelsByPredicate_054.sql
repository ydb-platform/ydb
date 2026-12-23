PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE i32 = 1 AND (s = 'a' OR NOT (u = 'b'u)) ORDER BY id;
