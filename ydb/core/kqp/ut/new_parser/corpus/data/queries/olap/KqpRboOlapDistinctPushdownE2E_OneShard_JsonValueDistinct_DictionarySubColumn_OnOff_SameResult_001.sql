--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";

        PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
        PRAGMA Kikimr.OptForceOlapPushdownDistinct = "jsonDoc";

        PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "100";


        SELECT DISTINCT JSON_VALUE(json_payload, "$.\"a.b.c\"") AS jsonDoc FROM `/Root/olapStore/olapTable`
WHERE JSON_VALUE(json_payload, "$.other") = "grp_1"
LIMIT 100
