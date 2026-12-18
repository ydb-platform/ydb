#pragma once

#include <ydb/public/api/protos/ydb_cms.pb.h>

#include <util/generic/strbuf.h>
#include <util/generic/vector.h>

#include <optional>

namespace NYdb::NConsoleClient::NDatabase {

struct TQuotaPatch {
    std::optional<ui64> Hard;
    std::optional<ui64> Soft;

    explicit operator bool() const {
        return Hard.has_value() || Soft.has_value();
    }

    void Apply(Ydb::Cms::DatabaseQuotas& quotas) const;
};

ui64 ParseNumber(TStringBuf value, TStringBuf field, bool allowZero = false);
void ParseStorageUnits(const TVector<TString>& values, google::protobuf::RepeatedPtrField<Ydb::Cms::StorageUnits>& units);
void ValidateStorageCounts(const google::protobuf::RepeatedPtrField<Ydb::Cms::StorageUnits>& units,
    const google::protobuf::RepeatedPtrField<Ydb::Cms::StorageUnits>& existing = {});
void VerifyStorageRemoval(const Ydb::Cms::AlterDatabaseRequest& request,
    const Ydb::Cms::GetDatabaseStatusResult& before, const Ydb::Cms::GetDatabaseStatusResult& after);

} // namespace NYdb::NConsoleClient::NDatabase
