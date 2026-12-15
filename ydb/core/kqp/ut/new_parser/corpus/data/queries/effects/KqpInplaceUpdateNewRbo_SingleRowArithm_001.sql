--!syntax_v1
           PRAGMA kikimr.OptEnableInplaceUpdate = 'true';
DECLARE $key AS Uint64;
           DECLARE $x AS Uint64;
           DECLARE $y AS Double;

           UPDATE `/Root/InplaceUpdate` SET
               ValueInt = (ValueInt + $x) * ($x + 1ul),
               ValueDbl = (ValueDbl - $y) / ($y + 1.)
           WHERE Key = $key
