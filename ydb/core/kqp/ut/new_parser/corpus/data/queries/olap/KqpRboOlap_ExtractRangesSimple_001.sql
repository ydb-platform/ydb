SELECT `timestamp` FROM `/Root/olapStore/olapTable`
    WHERE
        (`timestamp` < CAST(1000100 AS Timestamp) AND `timestamp` > CAST(1000095 AS Timestamp))
        AND (`uid` != 'uuu')
    ORDER BY `timestamp`
    LIMIT 1000;
