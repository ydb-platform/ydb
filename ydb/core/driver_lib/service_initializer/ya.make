LIBRARY()

SRCS(
    factory.h
    service_initializer.cpp
    service_initializer.h
    service_mask.h
)

PEERDIR(
    ydb/library/actors/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
