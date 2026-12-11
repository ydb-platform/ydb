--!syntax_v1
    DECLARE $in_value AS String;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
String_column = $in_value
