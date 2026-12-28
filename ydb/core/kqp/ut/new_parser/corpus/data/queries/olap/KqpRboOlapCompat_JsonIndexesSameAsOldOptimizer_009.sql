SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") = "1b4" AND JSON_VALUE(Col2, "$.\"a\"") = "a4" ORDER BY Col1
