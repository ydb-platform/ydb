PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
INSERT INTO `/Root/T` (pk, u, payload) VALUES (-1, 42, "first-aborted"u);
