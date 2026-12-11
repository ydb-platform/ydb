$rowKeys = SELECT rowKey FROM `/Root/GlobalKeyToRows` WHERE globalKey = 1;
SELECT COUNT(*) FROM `/Root/Rows` WHERE rowKey IN $rowKeys;
