PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE str ILIKE '%QUX' ORDER BY id
