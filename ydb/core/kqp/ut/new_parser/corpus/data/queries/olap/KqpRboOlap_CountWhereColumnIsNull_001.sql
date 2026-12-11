SELECT COUNT(*), COUNT(level)
FROM `/Root/olapStore/olapTable`
WHERE level IS NULL
GROUP BY level
