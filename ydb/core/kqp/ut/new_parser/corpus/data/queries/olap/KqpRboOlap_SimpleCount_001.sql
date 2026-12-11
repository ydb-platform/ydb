SELECT COUNT(level)
FROM `/Root/olapStore/olapTable`
WHERE StartsWith(uid, "uid_")
