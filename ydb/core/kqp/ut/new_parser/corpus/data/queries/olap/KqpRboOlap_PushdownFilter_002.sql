PRAGMA Kikimr.OptEnableOlapPushdown = "false";

--!syntax_v1
SELECT * FROM `/Root/olapStore/olapTable` WHERE resource_id = "5"u;
