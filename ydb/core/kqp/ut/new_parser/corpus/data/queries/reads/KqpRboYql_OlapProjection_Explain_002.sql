PRAGMA kikimr.OptEnableOlapPushdownProjections="true";
PRAGMA YqlSelect = 'force';

SELECT a, JSON_VALUE(jsonDoc, "$.\"a.b.c\"") as result
FROM `/Root/foo`
WHERE timestamp = Timestamp("1970-01-01T00:00:03.000001Z")
ORDER BY a
LIMIT 1;
