LIBRARY()

SRCDIR(yql/essentials/sql/v1/ide/completion/name/service/static)

SRCS(
    name_index.cpp
    name_service.cpp
    name_set_json.cpp
    name_set.cpp
)

PEERDIR(
    yql/essentials/sql/v1/ide/completion/name/service
    yql/essentials/sql/v1/ide/completion/name/service/ranking
    yql/essentials/sql/v1/ide/completion/name/service/union
    yql/essentials/sql/v1/ide/completion/text
)

END()
