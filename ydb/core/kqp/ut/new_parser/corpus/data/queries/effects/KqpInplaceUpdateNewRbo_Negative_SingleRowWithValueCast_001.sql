--!syntax_v1
           PRAGMA kikimr.OptEnableInplaceUpdate = 'true';
DECLARE $key AS Uint64;
           DECLARE $value AS Int32; -- not Uint64

           UPDATE `/Root/InplaceUpdate` SET
               ValueInt = $value
           WHERE Key = $key
