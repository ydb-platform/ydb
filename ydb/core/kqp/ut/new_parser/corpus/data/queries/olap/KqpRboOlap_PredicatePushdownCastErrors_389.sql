--!syntax_v1
    DECLARE $in_value AS String;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
Utf8_column = $in_value
