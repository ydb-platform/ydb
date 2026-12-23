--!syntax_v1
    DECLARE $in_value AS UInt16;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
UInt64_column = $in_value
