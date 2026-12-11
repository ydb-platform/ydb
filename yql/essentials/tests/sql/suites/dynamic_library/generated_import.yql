PRAGMA DynamicLibrary('a', @@
    $make = () -> {
        $import = FuncCode('LazyBind!', AtomCode('/dynlib/b'), AtomCode('$value'));
        RETURN EvaluateCode($import);
    };
    EXPORT $make;
@@);

PRAGMA DynamicLibrary('b', '$value = 42; EXPORT $value;');

$make = DynamicImport('a', '$make');

SELECT
    $make()
;
