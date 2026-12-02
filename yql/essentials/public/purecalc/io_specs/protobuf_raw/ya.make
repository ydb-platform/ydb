LIBRARY()

PEERDIR(
    library/cpp/time_provider
    yql/essentials/public/purecalc/interface
    yql/essentials/public/purecalc/helpers/protobuf
)

SRCS(
    proto_holder.cpp
    spec.cpp
    spec.h
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    no_llvm
)
