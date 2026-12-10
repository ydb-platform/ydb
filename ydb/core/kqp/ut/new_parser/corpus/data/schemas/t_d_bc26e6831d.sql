CREATE TABLE `/Root/t` (id Int64 NOT NULL, value String, a Int32 NOT NULL, PRIMARY KEY(id), INDEX by_value GLOBAL ON (value));
CREATE TABLE `/Root/d` (k Decimal(7,0), id Int64 NOT NULL, PRIMARY KEY(k));
