LIBRARY()

SRCS(
    factory.h
    service_initializer.cpp
    service_initializer.h
    service_mask.h
)

END()

RECURSE_FOR_TESTS(
    ut
)
