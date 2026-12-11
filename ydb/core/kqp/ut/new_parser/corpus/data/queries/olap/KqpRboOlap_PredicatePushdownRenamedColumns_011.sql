PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT s.ts, s.lvl FROM 
            (SELECT `timestamp` AS ts, `level` AS lvl, `resource_id` AS rid, `uid` AS u
             FROM `/Root/olapStore/olapTable`) AS s
         WHERE s.lvl IS NULL OR s.lvl > 3 ORDER BY s.ts
