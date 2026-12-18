#include "ydb_database_config.h"

#include <ydb/public/lib/ydb_cli/common/command.h>

#include <util/generic/map.h>
#include <util/string/cast.h>

#include <algorithm>

namespace NYdb::NConsoleClient::NDatabase {

void TQuotaPatch::Apply(Ydb::Cms::DatabaseQuotas& quotas) const {
    if (Hard) {
        quotas.set_data_size_hard_quota(*Hard);
    }
    if (Soft) {
        quotas.set_data_size_soft_quota(*Soft);
    }
}

ui64 ParseNumber(TStringBuf value, TStringBuf field, bool allowZero) {
    ui64 number = 0;
    if (value.empty() || !std::all_of(value.begin(), value.end(), [](char c) { return c >= '0' && c <= '9'; })
        || !TryFromString(value, number) || (!allowZero && !number)) {
        throw TMisuseException() << "'" << field << "' must be " << (allowZero ? "a nonnegative" : "a positive") << " integer.";
    }
    return number;
}

void ParseStorageUnits(const TVector<TString>& values, google::protobuf::RepeatedPtrField<Ydb::Cms::StorageUnits>& units) {
    for (const auto& value : values) {
        TStringBuf kind, count;
        if (!TStringBuf(value).TrySplit(':', kind, count) || kind.empty()) {
            throw TMisuseException() << "Expected KIND:COUNT, got '" << value << "'.";
        }
        const ui64 size = ParseNumber(count, "storage unit count");
        auto& unit = *units.Add();
        unit.set_unit_kind(TString(kind));
        unit.set_count(size);
    }
}

void VerifyStorageRemoval(const Ydb::Cms::AlterDatabaseRequest& request,
    const Ydb::Cms::GetDatabaseStatusResult& before, const Ydb::Cms::GetDatabaseStatusResult& after) {
    if (after.generation() == before.generation()) {
        // A replay of the last idempotency key doesn't change the generation.
        throw yexception() << "No new storage change was recorded. The request may be a replay."
            << " Check database status before retrying.";
    }
    if (after.generation() != before.generation() + 1) {
        throw yexception() << "Database settings changed concurrently. Check database status before retrying the removal.";
    }

    TMap<TString, ui64> expected;
    for (const auto& unit : before.required_resources().storage_units()) {
        expected[TString(unit.unit_kind())] = unit.count();
    }
    for (const auto& unit : request.storage_units_to_remove()) {
        auto& remaining = expected[TString(unit.unit_kind())];
        if (remaining <= unit.count()) {
            throw yexception() << "The server did not apply the requested storage reduction for '" << unit.unit_kind()
                << "'. Check database status and server support for storage removal.";
        }
        remaining -= unit.count();
    }
    TMap<TString, ui64> actual;
    for (const auto& unit : after.required_resources().storage_units()) {
        actual[TString(unit.unit_kind())] = unit.count();
    }
    if (expected != actual) {
        throw yexception() << "The server accepted the request but the requested storage group counts do not match."
            << " This server may not support storage removal. Check database status before retrying.";
    }
}

} // namespace NYdb::NConsoleClient::NDatabase
