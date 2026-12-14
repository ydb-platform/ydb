PRAGMA kikimr.OptEnableOlapPushdownRegexp = "true";
SELECT id FROM `/Root/foo` WHERE
u_str REGEXP 'nomatch' ORDER BY id
