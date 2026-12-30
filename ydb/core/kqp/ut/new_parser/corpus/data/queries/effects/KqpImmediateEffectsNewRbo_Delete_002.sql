--!syntax_v1

SELECT * FROM TestImmediateEffects;
DELETE FROM TestImmediateEffects WHERE Key = 2;

SELECT * FROM TestImmediateEffects;
