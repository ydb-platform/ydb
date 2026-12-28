SELECT `timestamp` FROM `/Root/olapStore/olapTable` WHERE
        `level` >= 1 AND
`uid` NOT LIKE "%30000%"
