PRAGMA kikimr.OptEnableOlapPushdownRegexp = "true";
SELECT id FROM `/Root/foo` WHERE
str REGEXP 'foo.ar' ORDER BY id
