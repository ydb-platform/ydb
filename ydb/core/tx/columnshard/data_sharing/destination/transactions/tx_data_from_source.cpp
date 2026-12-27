#include "tx_data_from_source.h"

#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>

namespace NKikimr::NOlap::NDataSharing {

namespace {

void RestoreDictionaryIds(
    google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TOlapColumnDescription>& columns, const THashMap<ui32, ui64>* dictionaryIds) {
    for (auto& column : columns) {
        const auto& constructor = column.GetDataAccessorConstructor();
        if (!constructor.HasSubColumns() || !constructor.GetSubColumns().HasSettings()) {
            continue;
        }
        auto* settings = column.MutableDataAccessorConstructor()->MutableSubColumns()->MutableSettings();
        settings->ClearDictionaryId();
        if (settings->GetFormatVersion() == 2 && dictionaryIds) {
            if (const auto* dictionaryId = dictionaryIds->FindPtr(column.GetId())) {
                settings->SetDictionaryId(*dictionaryId);
            }
        }
    }
}

}   // namespace

bool TTxDataFromSource::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    using namespace NKikimr::NColumnShard;

    NIceDb::TNiceDb db(txc.DB);
    for (const auto& info : SchemeHistory) {
        auto proto = info.GetProto();
        const auto* dictionaryIds = Self->TablesManager.GetDictionaryIds().FindPtr(info.GetSchema().GetVersion());
        if (proto.HasSchema()) {
            RestoreDictionaryIds(*proto.MutableSchema()->MutableColumns(), dictionaryIds);
        }
        if (proto.HasDiff()) {
            RestoreDictionaryIds(*proto.MutableDiff()->MutableUpsertColumns(), dictionaryIds);
        }
        Schema::SaveSchemaPresetVersionInfo(db, proto.GetId(), info.GetSnapshot(), proto);
    }

    auto& index = Self->TablesManager.MutablePrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>();

    for (auto& info : SchemeHistory) {
        index.RegisterOldSchemaVersion(info.GetSnapshot(), info.GetProto().GetId(), info.GetSchema());
    }

    TDbWrapper dbWrapper(txc.DB, nullptr);

    {
        ui64* lastPortionPtr = index.GetLastPortionPointer();
        for (auto&& i : PortionsByPathId) {
            auto it = Session->GetPathIds().find(i.first);
            YDB_LOG_VERIFY(it != Session->GetPathIds().end());
            i.second.InitPortionIds(lastPortionPtr, it->second);
        }
        dbWrapper.WriteCounter(TColumnEngineForLogs::LAST_PORTION, *lastPortionPtr);
    }
    THashMap<TString, THashSet<NBlobCache::TUnifiedBlobId>> sharedBlobIds;
    for (auto&& i : PortionsByPathId) {
        for (auto&& p : i.second.GetPortions()) {
            index.GetGranuleVerified(p->GetPortionInfo().GetPathId()).AppendPortionOnExecute(dbWrapper, *p);
        }
    }
    db.Table<Schema::DestinationSessions>()
        .Key(Session->GetSessionId())
        .Update(NIceDb::TUpdate<Schema::DestinationSessions::Cursor>(Session->SerializeCursorToProto().SerializeAsString()));
    index.GetDataStats()->PersistEssentials(dbWrapper);
    return true;
}

void TTxDataFromSource::DoComplete(const TActorContext& /*ctx*/) {
    Session
        ->DataReceived(std::move(PortionsByPathId), Self->TablesManager.MutablePrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>(),
            Self->GetStoragesManager())
        .Validate();
    Session->SendCurrentCursorAck(*Self, SourceTabletId);
}

TTxDataFromSource::TTxDataFromSource(NColumnShard::TColumnShard* self, const std::shared_ptr<TDestinationSession>& session,
    THashMap<TInternalPathId, NEvents::TPathIdData>&& portionsByPathId, std::vector<NOlap::TSchemaPresetVersionInfo>&& schemas,
    const TTabletId sourceTabletId)
    : TBase(self, "data_from_source")
    , Session(session)
    , PortionsByPathId(std::move(portionsByPathId))
    , SchemeHistory(std::move(schemas))
    , SourceTabletId(sourceTabletId)
{
    for (auto&& i : PortionsByPathId) {
        for (ui32 p = 0; p < i.second.GetPortions().size();) {
            if (Session->TryTakePortionBlobs(Self->GetIndexAs<TColumnEngineForLogs>().GetVersionedIndex(), *i.second.GetPortions()[p])) {
                ++p;
            } else {
                i.second.MutablePortions()[p] = std::move(i.second.MutablePortions().back());
                i.second.MutablePortions()[p]->MutablePortionInfo().ResetShardingVersion();
                i.second.MutablePortions().pop_back();
            }
        }
    }
}
}   // namespace NKikimr::NOlap::NDataSharing
