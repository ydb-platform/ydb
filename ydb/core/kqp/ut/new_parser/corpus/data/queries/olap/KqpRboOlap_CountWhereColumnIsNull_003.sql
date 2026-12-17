SELECT COUNT(*), COUNT(level)
FROM `/Root/olapStore/olapTable`
WHERE level IS NULL AND uid IS NOT NULL
