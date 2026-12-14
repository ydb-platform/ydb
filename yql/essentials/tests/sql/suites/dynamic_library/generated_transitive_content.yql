PRAGMA DynamicLibrary('a', @@
    $make = () -> {
        $import = FuncCode('LazyBind!', AtomCode('/dynlib/b'), AtomCode('$make'));
        $function = EvaluateCode($import);
        RETURN $function();
    };
    EXPORT $make;
@@);

$blocker = '$unused = 1;' || 'EXPORT $unused;';

PRAGMA DynamicLibrary('blocker', $blocker);
PRAGMA DynamicLibrary('b', @@$make = () -> { RETURN '$value = 42; EXPORT $value;'; }; EXPORT $make;@@);

$make = DynamicImport('a', '$make');
$content = $make();

PRAGMA DynamicLibrary('c', $content);

$value = DynamicImport('c', '$value');

SELECT
    $value
;
