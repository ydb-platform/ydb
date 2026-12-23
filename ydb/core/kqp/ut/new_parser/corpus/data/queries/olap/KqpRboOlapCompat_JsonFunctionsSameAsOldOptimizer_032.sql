SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") ILIKE "%V%1%" AND JSON_VALUE(jsonval, "$.col1") ILIKE "%a%l%" ORDER BY id
