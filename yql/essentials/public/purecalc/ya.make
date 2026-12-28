YQL_LIBRARY()

INCLUDE(ya.make.inc)

PEERDIR(
    yql/essentials/public/purecalc/abi
)

END()

RECURSE(
    abi
    abi/no_llvm
    examples
    helpers
    interface
    io_specs
    no_llvm
)

RECURSE_FOR_TESTS(
    ut
)
