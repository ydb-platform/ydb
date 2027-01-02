LIBRARY()

GENERATE_ENUM_SERIALIZATION(error.h)

SRCS(
    affinity.cpp
    backoff_delay_provider.cpp
    block_buffer.cpp
    block_data_ref.cpp
    context.cpp
    error_utils.cpp
    error.cpp
    format.cpp
    guarded_sglist.cpp
    helpers.cpp
    page_size.cpp
    ring_buffer.cpp
    scheduler_test.cpp
    scheduler.cpp
    sglist_iter.cpp
    sglist_test.cpp
    sglist.cpp
    startable.cpp
    task_queue.cpp
    thread.cpp
    thread_park.cpp
    thread_pool.cpp
    timer_test.cpp
    timer.cpp
    zeroes.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/protos
    ydb/core/protos

    ydb/library/actors/prof

    library/cpp/lwtrace
    library/cpp/json/writer
    library/cpp/threading/future

    util
)

END()

RECURSE_FOR_TESTS(
    ut
)
