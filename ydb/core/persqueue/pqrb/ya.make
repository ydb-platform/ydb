LIBRARY()

SRCS(
    mirror_describer.cpp
    partition_scale_request.cpp
    partition_scale_manager.cpp
    partition_scale_manager_graph_cmp.cpp
    read_balancer__balancing_app.cpp
    read_balancer__balancing.cpp
    read_balancer__metrics.cpp
    read_balancer__sqs_metrics.cpp
    read_balancer__ymq_quotas.cpp
    read_balancer__mlp_balancing.cpp
    read_balancer__mlp_partition_selector.cpp
    read_balancer_app.cpp
    read_balancer.cpp
    read_balancer_partition_location.cpp
)

GENERATE_ENUM_SERIALIZATION(read_balancer__balancing.h)

PEERDIR(
    contrib/libs/fmt
    library/cpp/cgiparam
    library/cpp/containers/absl
    library/cpp/html/pcdata
    ydb/core/base
    ydb/core/engine/minikql
    ydb/core/persqueue/events
    ydb/core/persqueue/common
    ydb/core/persqueue/public
    ydb/core/persqueue/public/metrics
)

END()

RECURSE_FOR_TESTS(
    ut
)
