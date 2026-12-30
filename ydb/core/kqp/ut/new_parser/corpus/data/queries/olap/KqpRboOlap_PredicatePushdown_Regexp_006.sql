PRAGMA kikimr.OptEnableOlapPushdownRegexp = "true";
SELECT id FROM `/Root/foo` WHERE
str REGEXP '.*foo.*' ORDER BY id
