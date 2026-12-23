PROTO_LIBRARY()

IF (MAPSMOBI_BUILD_TARGET AND CPP_PROTO)
    # The YQL issue registry parses text protobufs and validates enum descriptors.
    SET_APPEND(CPP_PROTO_OPTS --cpp_opt=code_size)
ENDIF()

SRCS(
    issue_id.proto
    issue_message.proto
    issue_severity.proto
)

EXCLUDE_TAGS(GO_PROTO)

END()
