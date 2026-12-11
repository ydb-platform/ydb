SELECT level, c FROM (SELECT level, COUNT(*) AS c FROM `/Root/olapStore/olapTable` GROUP BY level) WHERE c > 50 ORDER BY level
