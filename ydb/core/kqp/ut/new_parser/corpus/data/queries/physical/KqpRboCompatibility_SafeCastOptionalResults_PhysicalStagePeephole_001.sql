DECLARE $rows AS List<Struct<value:Decimal(7,0),number:Int32,text:String,nullable:Int32?>>;
SELECT
    CAST(value AS Decimal(7,0)?) AS value,
    CAST(number AS Decimal(7,0)?) AS numeric_decimal,
    CAST(number AS String?) AS numeric_string,
    CAST(text AS Decimal(7,0)?) AS parsed_decimal,
    CAST(value AS Decimal(7,0)??) AS nested_decimal,
    CAST(nullable AS String??) AS nested_string
FROM AS_TABLE($rows) ORDER BY number DESC;
