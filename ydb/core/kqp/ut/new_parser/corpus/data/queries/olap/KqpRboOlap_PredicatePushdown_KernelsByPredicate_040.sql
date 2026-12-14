PRAGMA Kikimr.OptEnableOlapPushdown = 'false'; SELECT id FROM `/Root/t` WHERE s || 'x' = 'ax' ORDER BY id;
