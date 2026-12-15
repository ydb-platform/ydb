PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE IF(i32 > 1, i32, 0) = 2 ORDER BY id;
