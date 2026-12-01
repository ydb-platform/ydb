#pragma once

#include <library/cpp/json/json_value.h>

namespace NKikimrChangeExchange {
    class TCdcChecksumCheckpoint;
    class TCdcChecksumResult;
}

namespace NKikimr::NChangeExchange {

bool IsCdcChecksum(const NJson::TJsonValue& json);
bool ParseCdcChecksum(const NJson::TJsonValue& json, NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint);
bool ParseCdcChecksum(const NJson::TJsonValue& json, NKikimrChangeExchange::TCdcChecksumResult& result);

}
