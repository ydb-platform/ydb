--!syntax_v1
PRAGMA Kikimr.OptEnableOlapPushdown = "true";

SELECT SUM(DISTINCT `level`) FROM `/Root/olapStore/olapTable`
