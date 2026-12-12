--!syntax_v1

SELECT
    COUNT(*), MAX(`resource_id`), MAX(`timestamp`), MIN(LENGTH(`message`))
FROM `/Root/olapStore/olapTable`
