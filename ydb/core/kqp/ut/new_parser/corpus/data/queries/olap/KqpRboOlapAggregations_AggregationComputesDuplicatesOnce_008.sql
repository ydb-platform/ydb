SELECT level, c, c AS d FROM (SELECT level, COUNT(*) AS c FROM `/Root/olapStore/olapTable` GROUP BY level) ORDER BY level
