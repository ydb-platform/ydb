YQL_LIBRARY()
SRCS(
    layers.cpp
    layers_fwd.cpp
    layers_integration.cpp
    remote_layer_provider.cpp
    utils.cpp
)
PEERDIR(
    yql/essentials/ast
    library/cpp/threading/future
)
END()

RECURSE(
    impl
)

RECURSE_FOR_TESTS(
    ut
)
