CREATE TABLE movements (id Int64 NOT NULL, emp String, amount Int32, PRIMARY KEY(id));
CREATE TABLE employees (emp String NOT NULL, dept String, PRIMARY KEY(emp));
CREATE TABLE rules (id Int64 NOT NULL, emp String, dept String, PRIMARY KEY(id));
CREATE TABLE totals (id BigSerial NOT NULL, emp String, total Int32, PRIMARY KEY(id));
