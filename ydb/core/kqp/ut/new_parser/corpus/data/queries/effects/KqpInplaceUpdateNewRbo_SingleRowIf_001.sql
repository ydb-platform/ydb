--!syntax_v1
           PRAGMA kikimr.OptEnableInplaceUpdate = 'true';
DECLARE $key AS Uint64;

           $trim = ($v, $min, $max) -> {
               RETURN CASE
                   WHEN $v > $max THEN $max
                   WHEN $v < $min THEN $min
                   ELSE $v
               END;
           };

           UPDATE `/Root/InplaceUpdate` SET
               ValueInt = $trim(ValueInt, 0ul, 10ul) + 1ul,
               ValueDbl = $trim(ValueDbl, 0., 10.) / 10.0
           WHERE Key = $key
