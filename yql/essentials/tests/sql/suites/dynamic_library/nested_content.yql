$content = EvaluateExpr('/*prefix*/' || '$value = 42; EXPORT $value;');

PRAGMA DynamicLibrary('a', $content);

$value = DynamicImport('a', '$value');
$generated = '$value = ' || CAST($value AS String) || '; EXPORT $value;';

PRAGMA DynamicLibrary('b', $generated);

$result = DynamicImport('b', '$value');

SELECT
    $result
;
