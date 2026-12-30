$input = AsList(
    <|value: ""|>,
    <|value: "a"|>,
    <|value: "aax"|>,
    <|value: "xaax"|>,
    <|value: "xaaxaaxaa"|>,
    <|value: "XAXA"|>,
    <|value: "7"|>,
    <|value: "QC transfer task JAVA"|>
);
$match = Hyperscan::Match("*");
SELECT $match(value) AS match FROM AS_TABLE($input);
