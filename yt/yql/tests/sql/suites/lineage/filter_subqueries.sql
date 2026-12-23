USE plato;

INSERT INTO OutputMembershipFiltered
SELECT key FROM Input WHERE value IN (SELECT key FROM OtherInput WHERE subkey = '1');

INSERT INTO OutputNestedMembership
SELECT key FROM Input WHERE value IN (
    SELECT key FROM OtherInput WHERE value IN (SELECT subkey FROM Input)
);

INSERT INTO OutputScalarSubquery
SELECT key FROM Input WHERE value = (SELECT key FROM OtherInput WHERE subkey = '1' LIMIT 1);
