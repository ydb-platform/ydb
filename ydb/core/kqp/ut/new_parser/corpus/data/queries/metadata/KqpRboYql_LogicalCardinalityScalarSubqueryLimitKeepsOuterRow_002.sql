PRAGMA YqlSelect = 'force';
   DECLARE $n AS Uint64;
   DECLARE $skip AS Uint64;
   SELECT (SELECT COUNT(*) AS cnt FROM `/Root/t`
LIMIT $n OFFSET $skip) AS value;
