SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a\".\"b\"") = "merged_nested"
