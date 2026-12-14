PRAGMA DynamicLibrary('name', '$value = 2; EXPORT $value;');
PRAGMA DynamicLibrary('name.sql', '$value = 3; EXPORT $value;');
PRAGMA DynamicLibrary('name.yql', '$value = 4; EXPORT $value;');
PRAGMA DynamicLibrary('name.yqls', '$value = 5; EXPORT $value;');

$name = DynamicImport('name', '$value');
$sql = DynamicImport('name.sql', '$value');
$yql = DynamicImport('name.yql', '$value');
$yqls = DynamicImport('name.yqls', '$value');

SELECT
    $name,
    $sql,
    $yql,
    $yqls
;
