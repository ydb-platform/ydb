LIBRARY()

SRCS(
    yql_codec_type_flags.cpp
)

GENERATE_ENUM_SERIALIZATION(yql_codec_type_flags.h)

PEERDIR_FROM_POLICY(
    ALLOW
    quality/user_sessions/createlib/qb3/parser
)

END()
