#pragma once

#include <ydb/core/protos/change_exchange.pb.h>
#include <library/cpp/json/json_value.h>

namespace NKikimr::NChangeExchange {

bool IsCdcChecksum(const NJson::TJsonValue& json);
NJson::TJsonValue SerializeCdcChecksum(const NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint);
NJson::TJsonValue SerializeCdcChecksum(const NKikimrChangeExchange::TCdcChecksumResult& result);
bool ParseCdcChecksum(const NJson::TJsonValue& json, NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint);
bool ParseCdcChecksum(const NJson::TJsonValue& json, NKikimrChangeExchange::TCdcChecksumResult& result);
}
