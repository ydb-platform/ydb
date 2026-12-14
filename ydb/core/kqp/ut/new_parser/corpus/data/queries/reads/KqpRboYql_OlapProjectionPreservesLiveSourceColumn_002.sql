PRAGMA YqlSelect = 'force';
PRAGMA Kikimr.OptEnableOlapPushdownProjections = 'true';
SELECT doc, JSON_VALUE(doc, '$.x') AS x FROM `/Root/docs`;
