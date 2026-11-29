LIBRARY()
SRCS(yql_qyt_read_session.cpp yql_qyt_message_stream_client.cpp yql_yt_client.cpp)
PEERDIR(
    library/cpp/json
    ydb/library/yql/providers/abstract
    ydb/library/yql/providers/abstract/message_stream
    ydb/library/yql/providers/common/token_accessor/client
    yql/essentials/public/issue
    yt/yt/client
)
YQL_LAST_ABI_VERSION()
END()
RECURSE_FOR_TESTS(ut)
