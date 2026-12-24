GTEST()

IF (OS_LINUX AND SANITIZER_TYPE != "memory")
    SRCS(madvise_ut.cpp)
    PEERDIR(ydb/library/actors/interconnect/rdma)
    LDFLAGS(-Wl,--wrap=madvise)
ENDIF()

END()
