--!syntax_v1

INSERT INTO SecondaryWithDataColumns (Key, Index2, Value) VALUES
    ("Primary2", "Secondary2", "Value2");

UPSERT INTO SecondaryWithDataColumns (Key, Index2, Value) VALUES
    ("Primary2", "Secondary22", "Value22");

SELECT ExtPayload, Index2, Key, Value FROM SecondaryWithDataColumns VIEW Index;
