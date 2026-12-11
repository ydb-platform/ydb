PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE StartsWith(u, 'a'u) ORDER BY id;
