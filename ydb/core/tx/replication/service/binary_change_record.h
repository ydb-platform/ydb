#pragma once

#include "lightweight_schema.h"

#include <ydb/core/change_exchange/change_record.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/scheme/scheme_tablecell.h>

namespace NKikimr::NReplication::NService {

class TBinaryChangeRecord final: public NChangeExchange::TChangeRecordBase {
    using TChange = NKikimrTxDataShard::TEvApplyReplicationChanges::TChange;

public:
    TBinaryChangeRecord(const TString& source, ui64 offset, TString&& body,
        const TLightweightSchema& schema, bool consistent);

    ui64 GetGroup() const override { return 0; }
    ui64 GetStep() const override { return Step; }
    ui64 GetTxId() const override { return TxId; }
    EKind GetKind() const override { return Kind; }
    size_t GetBodySize() const override { return BodySize; }
    void Accept(NChangeExchange::IVisitor& visitor) const override { visitor.Visit(*this); }
    void RewriteTxId(ui64 value) override { Change.SetWriteTxId(value); }

    TConstArrayRef<TCell> GetKey() const { return Key; }
    void Serialize(TChange& out) const { out.CopyFrom(Change); }
    const TString& GetError() const { return Error; }
    const NKikimrReplication::TSchemaChange& GetSchemaChange() const { return *SchemaChange; }

private:
    TString Parse(TStringBuf body, const TLightweightSchema& schema, bool consistent);

    EKind Kind = EKind::CdcDataChange;
    ui64 Step = 0;
    ui64 TxId = 0;
    size_t BodySize;
    TChange Change;
    // Cells refer to Change.Key for the entire lifetime of this record.
    TVector<TCell> Key;
    THolder<NKikimrReplication::TSchemaChange> SchemaChange;
    TString Error;
};

}
