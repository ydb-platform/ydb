--!syntax_v1
    DECLARE $in_value AS Int64;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
UInt32_column = $in_value
