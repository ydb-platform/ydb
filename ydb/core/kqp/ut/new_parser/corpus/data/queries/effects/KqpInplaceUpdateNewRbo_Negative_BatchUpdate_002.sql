--!syntax_v1
           PRAGMA kikimr.OptEnableInplaceUpdate = 'true';
DECLARE $key1 AS Uint64;
           DECLARE $value1 AS String;
           DECLARE $key2 AS Uint64;
           DECLARE $value2 AS String;

           $foo = ($x, $k1, $v1, $v2) -> {
               RETURN CASE $x
                   WHEN $k1 THEN $v1
                   ELSE $v2
               END;
           };

           UPDATE `/Root/InplaceUpdate` SET
               ValueStr = $foo(Key, $key1, $value1, $value2)
           WHERE Key IN [$key1, $key2]
