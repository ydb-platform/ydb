PRAGMA Kikimr.OptEnableOlapPushdown = 'false';
SELECT s.ts, s.lvl FROM 
            (SELECT `timestamp` AS ts, `level` AS lvl, `resource_id` AS rid, `uid` AS u
             FROM `/Root/olapStore/olapTable`) AS s
         WHERE s.u IS NOT NULL AND (s.rid < s.u OR s.lvl IS NULL) ORDER BY s.ts
