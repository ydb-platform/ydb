LIBRARY()

SRCS(
    json.cpp
)

PEERDIR(
    contrib/libs/rapidjson
    library/cpp/json
)

YQL_LAST_ABI_VERSION()

END()
