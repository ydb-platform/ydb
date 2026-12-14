$blocker = '$unused = 1;' || 'EXPORT $unused;';

PRAGMA DynamicLibrary('blocker', $blocker);
PRAGMA DynamicLibrary('a', @@$make = () -> { RETURN '$value = 42; EXPORT $value;'; }; EXPORT $make;@@);

$make = DynamicImport('a', '$make');
$generated = $make();

PRAGMA DynamicLibrary('b', $generated);

$value = DynamicImport('b', '$value');

SELECT
    $value
;
