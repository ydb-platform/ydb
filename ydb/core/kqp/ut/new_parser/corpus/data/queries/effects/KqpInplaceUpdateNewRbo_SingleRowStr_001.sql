--!syntax_v1
           PRAGMA kikimr.OptEnableInplaceUpdate = 'true';
DECLARE $key AS Uint64;
           DECLARE $value AS String;

           UPDATE `/Root/InplaceUpdate` SET
               ValueStr = Substring(ValueStr || $value, 1)
           WHERE Key = $key
