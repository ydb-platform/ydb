#include "compacted.h"
#include "constructor_portion.h"
#include "written.h"

#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/common/limits.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/abstract_scheme.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/versioned_index.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap {

std::shared_ptr<TPortionInfo> TPortionInfoConstructor::Build() {
    YDB_LOG_VERIFY(!Constructed);
    Constructed = true;
    std::shared_ptr<TPortionInfo> result;
    const bool enableGranularMemoryProfile = IS_DEBUG_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN_MEMORY);
    TMemoryProfileGuard mGuard0("portion_construct/general", !enableGranularMemoryProfile);
    {
        TMemoryProfileGuard mGuard0("portion_construct/meta::" + ::ToString(GetType()), enableGranularMemoryProfile);
        auto meta = MetaConstructor.Build();
        TMemoryProfileGuard mGuard("portion_construct/main::" + ::ToString(GetType()), enableGranularMemoryProfile);
        result = BuildPortionImpl(std::move(meta));
    }
    {
        TMemoryProfileGuard mGuard1("portion_construct/others::" + ::ToString(GetType()), enableGranularMemoryProfile);
        YDB_LOG_VERIFY(PathId);
        result->PathId = PathId;
        result->PortionId = GetPortionIdVerified();

        YDB_LOG_VERIFY(SchemaVersion && *SchemaVersion);
        result->SchemaVersion = *SchemaVersion;
        result->ShardingVersion = ShardingVersion;
    }

    static TAtomicCounter countValues = 0;
    static TAtomicCounter sumValues = 0;
    YDB_LOG_DEBUG("",
        {"memorySize", result->GetMemorySize()},
        {"dataSize", result->GetDataSize()},
        {"sum", sumValues.Add(result->GetMemorySize())},
        {"count", countValues.Inc()},
        {"sizeOfPortion", result->GetObjectSize()});
    return result;
}

ISnapshotSchema::TPtr TPortionInfoConstructor::GetSchema(const TVersionedIndex& index) const {
    YDB_LOG_VERIFY(SchemaVersion);
    auto schema = index.GetSchemaVerified(SchemaVersion.value());
    YDB_LOG_VERIFY(!!schema,
        {"details", TStringBuilder() << "cannot find schema for version " << SchemaVersion.value()});
    return schema;
}

std::shared_ptr<TPortionInfo> TWrittenPortionInfoConstructor::BuildPortionImpl(TPortionMeta&& meta) {
    auto result = std::make_shared<TWrittenPortionInfo>(std::move(meta), GetInsertWriteIdVerified());
    // Equal commit and removal snapshots encode an aborted write in LocalDB.
    if (CommitSnapshot && CommitSnapshot == RemoveSnapshot) {
        result->Abort(*CommitSnapshot);
        return result;
    }
    if (CommitSnapshot) {
        result->Commit(*CommitSnapshot);
    }
    if (RemoveSnapshot) {
        result->SetRemoveSnapshot(*RemoveSnapshot);
    }
    return result;
}

std::shared_ptr<TPortionInfo> TCompactedPortionInfoConstructor::BuildPortionImpl(TPortionMeta&& meta) {
    YDB_LOG_VERIFY(AppearanceSnapshot);
    auto result = std::make_shared<TCompactedPortionInfo>(std::move(meta), *AppearanceSnapshot);
    if (RemoveSnapshot) {
        result->SetRemoveSnapshot(*RemoveSnapshot);
    }
    return result;
}

}   // namespace NKikimr::NOlap
