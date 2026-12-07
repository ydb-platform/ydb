#pragma once

#include <ydb/core/base/events.h>
#include <ydb/core/base/row_version.h>
#include <ydb/core/scheme/scheme_tabledefs.h>

#include <ydb/library/actors/core/actor.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <memory>

namespace Ydb {
    enum StatusIds_StatusCode : int;
}

namespace Ydb::TableStats {
    class QueryStats;
}

namespace NKikimr::NReplication::NChecksum {

struct TTableChecksum {
    ui64 RowCount = 0;
    TString Hash;
};

struct TEvResult: TEventLocal<TEvResult, EventSpaceBegin(TKikimrEvents::ES_REPLICATION_CONTROLLER) + 100> {
    TEvResult();
    ~TEvResult() override;

    Ydb::StatusIds_StatusCode Status{};
    NYql::TIssues Issues;
    TTableChecksum Checksum;
    std::unique_ptr<const Ydb::TableStats::QueryStats> ScanStats;
};

struct TEvSnapshot: TEventLocal<TEvSnapshot, EventSpaceBegin(TKikimrEvents::ES_REPLICATION_CONTROLLER) + 101> {
    Ydb::StatusIds_StatusCode Status{};
    TRowVersion Snapshot = TRowVersion::Min();
};

struct TChecksumColumn {
    TString Name;
    TString Type;
    bool NotNull;

    bool operator==(const TChecksumColumn&) const = default;
};

using TChecksumSchema = THashMap<ui32, TChecksumColumn>;

struct TSettings {
    TString Database;
    TString Path;
    TTableId TableId;
    TMaybe<TChecksumSchema> Schema;
    TRowVersion Snapshot = TRowVersion::Min();
    TInstant Deadline;
    TMaybe<TString> UserToken;
    bool CollectScanStats = false;
    TString Algorithm = "CityHash64";
    bool ShowPrivatePath = false;
};

IActor* CreateChecksum(const TActorId& parent, TSettings settings);
IActor* PublishChecksum(const TActorId& parent, TSettings settings, THashSet<TString> changefeeds);
IActor* CreateSnapshot(const TActorId& parent, TString database, TString path, TInstant deadline);
void DiscardSnapshot(const TActorContext& ctx, const TString& database, const TString& path, TRowVersion version);

}
