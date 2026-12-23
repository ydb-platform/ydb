#pragma once

#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <util/generic/string.h>

#include <variant>

namespace NKikimr::NReplication::NSchemeEvents {

struct TOk {
};

struct TTimeout {
    TString Message;
};

struct TError {
    Ydb::StatusIds::StatusCode Code = Ydb::StatusIds::STATUS_CODE_UNSPECIFIED;
    TString Message;
};

template <typename TValue>
using TCallResult = std::variant<TValue, TTimeout, TError>;

}
