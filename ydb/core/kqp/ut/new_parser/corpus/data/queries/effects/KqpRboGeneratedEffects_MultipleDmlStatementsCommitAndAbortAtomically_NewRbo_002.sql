INSERT INTO TxStored (k, a, b) VALUES (1, 1, 2), (2, 2, 3);
UPDATE TxStored SET a = 5 WHERE k = 1;
DELETE FROM TxStored WHERE g = 23;
