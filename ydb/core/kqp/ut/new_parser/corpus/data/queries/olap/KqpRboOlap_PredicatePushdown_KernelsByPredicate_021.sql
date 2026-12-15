PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE CAST(s AS Utf8) = 'a'u ORDER BY id;
