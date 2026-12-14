--!syntax_v1
           PRAGMA kikimr.OptEnableInplaceUpdate = 'true';
DECLARE $key AS Uint64;
           DECLARE $value AS PgInt2;

           UPDATE `/Root/InplaceUpdate` SET
               ValueInt = $value
           WHERE Key = $key
