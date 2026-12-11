--!syntax_v1
           PRAGMA kikimr.OptEnableInplaceUpdate = 'true';
DECLARE $key AS Uint64;

           $foo = ($x) -> {
               $list = ListFromRange(1, 10);
               RETURN $x || ListConcat(Cast($list as List<String>), "..");
           };

           UPDATE `/Root/InplaceUpdate` SET
               ValueStr = $foo(ValueStr)
           WHERE Key = $key
