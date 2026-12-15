#include "granule.h"
#include "stages.h"

#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>

namespace NKikimr::NOlap::NLoading {

bool TGranuleOnlyPortionsReader::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    TDbWrapper db(txc.DB, &*DsGroupSelector);
    std::vector<TPortionInfo::TPtr> portions;
    const TVersionedIndex& versionedIndex = Engine->GetVersionedIndex();
    if (!db.LoadPortions([&](std::unique_ptr<TPortionInfoConstructor>&& portion, const NKikimrTxColumnShard::TIndexPortionMeta& metaProto) {
            if (portion->GetType() == EPortionType::Written) {
                const auto& written = static_cast<const TWrittenPortionInfoConstructor&>(*portion);
                if (!written.HasCommitSnapshot()) {
                    // the uncommitted_portions stage has already loaded them from the operations
                    YDB_LOG_VERIFY(Self->HasInsertedPortion(written.GetPortionIdVerified()),
                        {"portionId", written.GetPortionIdVerified()});
                    return true;
                }
            }
<<<<<<< HEAD
            const TIndexInfo& indexInfo = portion->GetSchema(*VersionedIndex)->GetIndexInfo();
            AFL_VERIFY(portion->MutableMeta().LoadMetadata(metaProto, indexInfo, *DsGroupSelector));
=======
            const TIndexInfo& indexInfo = portion->GetSchema(versionedIndex)->GetIndexInfo();
            YDB_LOG_VERIFY(portion->MutableMeta().LoadMetadata(metaProto, indexInfo, *DsGroupSelector));
>>>>>>> f64b7371bcf (CS fast start: C7: load portions in batches after the shard starts, behind a flag (#60181))
            portions.emplace_back(portion->Build());
            return true;
        }, Self->GetPathId())) {
        return false;
    }
    for (const auto& portion : portions) {
        Engine->AddPortionLoadedOnStart(*Self, portion);
    }
    return true;
}

bool TGranuleOnlyPortionsReader::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return db.Table<NColumnShard::Schema::IndexPortions>().Prefix(Self->GetPathId().GetRawValue()).Select().IsReady();
}

bool TGranuleColumnsReader::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    TDbWrapper db(txc.DB, &*DsGroupSelector);
    return db.LoadColumns([&](TColumnChunkLoadContextV2&& loadContext) {
        Context->Add(std::move(loadContext));
    }, Self->GetPathId());
}

bool TGranuleColumnsReader::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return db.Table<NColumnShard::Schema::IndexColumnsV2>().Prefix(Self->GetPathId().GetRawValue()).Select().IsReady();
}

bool TGranuleIndexesReader::DoExecute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    TDbWrapper db(txc.DB, &*DsGroupSelector);
    return db.LoadIndexes([&](const TInternalPathId /*pathId*/, const ui64 /*portionId*/, TIndexChunkLoadContext&& loadContext) {
        Context->Add(std::move(loadContext));
    }, Self->GetPathId());
}

bool TGranuleIndexesReader::DoPrecharge(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& /*ctx*/) {
    NIceDb::TNiceDb db(txc.DB);
    return db.Table<NColumnShard::Schema::IndexIndexes>().Prefix(Self->GetPathId().GetRawValue()).Select().IsReady();
}

bool TGranuleFinishAccessorsLoading::DoExecute(NTabletFlatExecutor::TTransactionContext& /*txc*/, const TActorContext& /*ctx*/) {
    THashMap<ui64, TPortionDataAccessors> constructors = Context->ExtractConstructors();
    AFL_VERIFY(Self->GetPortions().size() == constructors.size());
    for (auto&& i : Self->GetPortions()) {
        auto it = constructors.find(i.first);
        AFL_VERIFY(it != constructors.end());
        auto accessor =
            TPortionAccessorConstructor::BuildForLoading(i.second, it->second.DetachBuildInfo(), std::move(it->second.MutableIndexes()));
        Self->GetDataAccessorsManager()->AddPortion(accessor);
    }
    return true;
}

<<<<<<< HEAD
<<<<<<< HEAD
bool TGranuleFinishCommonLoading::DoExecute(NTabletFlatExecutor::TTransactionContext& /*txc*/, const TActorContext& /*ctx*/) {
    AFL_VERIFY(!Started);
    Started = true;
    Self->OnAfterPortionsLoad();
    return true;
}

=======
>>>>>>> f64b7371bcf (CS fast start: C7: load portions in batches after the shard starts, behind a flag (#60181))
bool TGranuleOptimizerLoading::DoExecute(NTabletFlatExecutor::TTransactionContext& /*txc*/, const TActorContext& /*ctx*/) {
    Self->AddPortionsToOptimizer(Self->GetActivePortions());
=======
bool TRegisterActivePortions::DoExecute(NTabletFlatExecutor::TTransactionContext& /*txc*/, const TActorContext& /*ctx*/) {
    Self->RegisterActivePortions(Self->GetActivePortions(), /*onLoad=*/true);
>>>>>>> 4abf06f2ed2 (Fix ColumnShard eviction after restart and scan cleanup test timing (#62889))
    return true;
}

}   // namespace NKikimr::NOlap::NLoading
