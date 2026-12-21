YQL_LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yql/essentials/public/purecalc/ya.make.inc)

PEERDIR(
    yql/essentials/public/purecalc/abi/impl
)

PEERDIR_FROM_POLICY(
    ALLOW
    logfeller/lib/purecalc$
)

END()
