--!syntax_v1
    DECLARE $in_value AS Int32;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
Int16_column = $in_value
