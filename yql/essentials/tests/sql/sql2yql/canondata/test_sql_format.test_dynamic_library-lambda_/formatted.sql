PRAGMA DynamicLibrary('lambdas', @@
    $identity = ($value) -> { RETURN $value; };
    EXPORT $identity;
@@, 'yql');

$identity = DynamicImport('lambdas', '$identity');

SELECT
    $identity(42) AS number,
    $identity('hello') AS text
;
