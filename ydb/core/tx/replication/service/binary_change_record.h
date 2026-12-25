#pragma once

#include "lightweight_schema.h"

#include <ydb/core/change_exchange/change_record.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/public/api/protos/ydb_cdc.pb.h>

namespace NKikimrTxDataShard {
    class TEvApplyReplicationChanges_TChange;
}

namespace NKikimrReplication {
    class TSchemaChange;
}

namespace NKikimr::NReplication::NService {

class TBinaryChangeRecord final: public NChangeExchange::TChangeRecordBase {
public:
    TBinaryChangeRecord(const TString& source, ui64 offset, TString&& body, const TLightweightSchema& schema,
        bool requireVirtualTimestamps);

    ui64 GetGroup() const override { return 0; }
    ui64 GetStep() const override { return Record.step(); }
    ui64 GetTxId() const override { return Record.tx_id(); }
    EKind GetKind() const override;
    void Accept(NChangeExchange::IVisitor& visitor) const override { visitor.Visit(*this); }
    void RewriteTxId(ui64 value) override { WriteTxId = value; }

    bool Validate(const TLightweightSchema& destination, NKikimrReplication::TSchemaChange& schema, TString& error) const;
    TConstArrayRef<TCell> GetKey() const { return Key; }
    void Serialize(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& out) const;

private:
    bool ParseSchema(NKikimrReplication::TSchemaChange& schema) const;

    Ydb::Cdc::ChangeRecord Record;
    TVector<TCell> Key; // Borrows the native bytes in Record.
    ui64 WriteTxId = 0;
    TString Error;
};

} // namespace NKikimr::NReplication::NService
