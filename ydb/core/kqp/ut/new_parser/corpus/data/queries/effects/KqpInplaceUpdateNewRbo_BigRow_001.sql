PRAGMA kikimr.OptEnableInplaceUpdate = 'true';

DECLARE $Key AS Uint32;

UPDATE `/Root/Temp` SET
    Value2 = Value1
WHERE Key = $Key
