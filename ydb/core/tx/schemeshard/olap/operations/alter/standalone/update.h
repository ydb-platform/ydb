#pragma once
#include "object.h"
#include <ydb/core/tx/schemeshard/olap/operations/alter/abstract/update.h>
#include <ydb/core/tx/schemeshard/olap/operations/alter/common/update.h>
#include <ydb/core/tx/schemeshard/olap/schema/update.h>
#include <ydb/core/tx/schemeshard/olap/statistics/update.h>
#include <ydb/core/tx/schemeshard/olap/ttl/update.h>

namespace NKikimr::NSchemeShard::NOlap::NAlter {

class TStandaloneSchemaUpdate: public TColumnTableUpdate {
private:
    using TBase = ISSEntityUpdate;
    bool UpdateSchema = false;
    bool UpdateTTL = false;
    std::shared_ptr<TStandaloneTable> TargetStandalone;
    TVector<ui32> NewlyNotNullColumns;
    virtual TConclusionStatus DoInitializeImpl(const TUpdateInitializationContext& context) override;
    virtual TConclusionStatus DoRestoreImpl(
        const TUpdateRestoreContext& context, const TColumnTableInfo::TPtr& alterData) override;
    virtual TConclusionStatus DoFinishImpl(const TUpdateFinishContext& context) override;

    virtual std::shared_ptr<TColumnTableInfo> GetTargetTableInfo() const override {
        return TargetStandalone->GetTableInfoPtrVerified();
    }

    virtual std::shared_ptr<ISSEntity> GetTargetSSEntity() const override {
        return TargetStandalone;
    }

    virtual std::set<ui64> DoGetShardIds() const override {
        if (!UpdateSchema && !UpdateTTL) {
            // Statistics-only alter: SchemeShard-local state change, no shard schema transaction.
            return {};
        }
        return TargetStandalone->GetTableInfoVerified().GetShardIdsSet();
    }

    virtual NKikimrTxColumnShard::ETransactionKind GetShardTransactionKind() const override {
        return NKikimrTxColumnShard::ETransactionKind::TX_KIND_SCHEMA;
    }

    virtual TString DoGetShardTxBodyString(const ui64 /*tabletId*/, const TMessageSeqNo& seqNo) const override {
        NKikimrTxColumnShard::TSchemaTxBody result;
        result.MutableSeqNo()->SetGeneration(seqNo.Generation);
        result.MutableSeqNo()->SetRound(seqNo.Round);

        auto& alter = *result.MutableAlterTable();
        FillToShardTx(alter);
        alter.SetPathId(TargetStandalone->GetPathId().LocalPathId);
        return result.SerializeAsString();
    }

    void FillToShardTx(NKikimrTxColumnShard::TAlterTable& shardAlter) const {
        if (UpdateSchema) {
            *shardAlter.MutableSchema() = TargetStandalone->GetTableSchemaProto();
        }
        if (UpdateTTL) {
            *shardAlter.MutableTtlSettings() = TargetStandalone->GetTableTTLProto();
        }
    }
public:
};

}
