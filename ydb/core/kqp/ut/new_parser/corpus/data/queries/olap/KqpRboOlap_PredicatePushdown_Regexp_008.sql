PRAGMA kikimr.OptEnableOlapPushdownRegexp = "true";
SELECT id FROM `/Root/foo` WHERE
str REGEXP 'nomatch' ORDER BY id
