PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT s.ts, s.lvl FROM 
            (SELECT `timestamp` AS ts, `level` AS lvl, `resource_id` AS rid, `uid` AS u
             FROM `/Root/olapStore/olapTable`) AS s
         WHERE s.lvl IS NOT NULL AND s.lvl > 2 ORDER BY s.ts
