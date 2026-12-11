--!syntax_v1
    DECLARE $in_value AS Float;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
Int16_column = $in_value
