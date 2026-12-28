(module
    (import "env" "memory" (memory i64 8 2097152))
    (import "env" "BridgeGetInt64" (func $get (param i64) (result i64)))
    (import "env" "BridgeMakeInt64" (func $make (param i64) (result i64)))
    (import "native_math" "host_add" (func $add (param i64 i64) (result i64)))
    (func (export "udf_add") (param i64) (param $r i64) (param $a i64) (param $b i64)
        (i64.store (local.get $r) (call $make (call $add (call $get (local.get $a)) (call $get (local.get $b)))))))
