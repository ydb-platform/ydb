PRAGMA DynamicLibrary('sexpr', @@(
    (let value (Int32 '42))
    (let identity (lambda '(value) value))
    (export value)
    (export identity)
)@@, 'yqls');

$value = DynamicImport('sexpr', 'value');
$identity = DynamicImport('sexpr', 'identity');

SELECT
    $identity($value)
;
