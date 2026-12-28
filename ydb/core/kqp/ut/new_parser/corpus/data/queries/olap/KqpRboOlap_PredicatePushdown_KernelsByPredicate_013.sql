PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE u LIKE '%ab%' ORDER BY id;
