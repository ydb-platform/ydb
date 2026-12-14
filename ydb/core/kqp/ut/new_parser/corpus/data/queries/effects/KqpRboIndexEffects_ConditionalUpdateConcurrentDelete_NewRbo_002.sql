PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
UPDATE `/Root/T` SET v = 200 WHERE pk = 1;
