--!syntax_v1
    DECLARE $in_value AS Double;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
UInt8_column = $in_value
