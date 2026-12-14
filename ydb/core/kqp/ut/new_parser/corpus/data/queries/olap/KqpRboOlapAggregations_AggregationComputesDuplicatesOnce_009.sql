SELECT a, a AS b, c FROM (SELECT SUM(level) AS a, COUNT(level) AS c FROM `/Root/olapStore/olapTable`)
