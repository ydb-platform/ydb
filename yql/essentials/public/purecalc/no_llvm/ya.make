YQL_LIBRARY()

INCLUDE(../ya.make.inc)

PEERDIR(
    yql/essentials/public/purecalc/abi/no_llvm
)

END()

RECURSE_FOR_TESTS(
    ut
)
