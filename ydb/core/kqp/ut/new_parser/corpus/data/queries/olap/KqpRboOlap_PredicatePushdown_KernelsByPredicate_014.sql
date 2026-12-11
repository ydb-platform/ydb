PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE ts > Timestamp('2020-01-01T00:00:00Z') ORDER BY id;
