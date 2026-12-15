--!syntax_v1
           PRAGMA kikimr.OptEnableInplaceUpdate = 'true';
DECLARE $key AS Uint32; -- not Uint64
           DECLARE $value AS String;

           UPDATE `/Root/InplaceUpdate` SET
               ValueStr = $value
           WHERE Key = $key
