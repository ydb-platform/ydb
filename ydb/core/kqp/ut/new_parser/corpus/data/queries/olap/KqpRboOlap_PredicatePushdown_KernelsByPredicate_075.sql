PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE COALESCE(i32, 0) > 1 ORDER BY id;
