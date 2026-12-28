--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";


        SELECT DISTINCT JSON_VALUE(json_payload, "$.\"a.b.c\"") AS jsonDoc FROM `/Root/olapStore/olapTable`
WHERE JSON_VALUE(json_payload, "$.other") = "grp_1"
LIMIT 100
