LIBRARY()

SRCS(page.cpp)

PEERDIR(library/cpp/monlib/dynamic_counters)

END()

RECURSE_FOR_TESTS(ut)
