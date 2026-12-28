PRAGMA kikimr.OptEnableOlapPushdownRegexp = "true";
SELECT id FROM `/Root/foo` WHERE
u_str REGEXP '.*foo.*' ORDER BY id
