--!syntax_v1
SELECT
    COUNT(*)
FROM `/Root/olapStore/olapTable`
GROUP BY level
