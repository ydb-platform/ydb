#pragma once

#include "lightweight_schema.h"

#include <ydb/core/change_exchange/change_record.h>
#include <ydb/core/io_formats/json/json_number_tokens.h>
#include <ydb/core/scheme/scheme_tablecell.h>

#include <ydb/public/api/protos/ydb_table.pb.h>

#include <library/cpp/json/json_reader.h>

#include <util/generic/maybe.h>
#include <util/memory/pool.h>

#include <memory>

namespace NKikimrTxDataShard {
    class TEvApplyReplicationChanges_TChange;
}

namespace NKikimrReplication {
    class TSchemaChange;
}

namespace NKikimr::NReplication::NService {

class TChangeRecordBuilder;

class TChangeRecord: public NChangeExchange::TChangeRecordBase {
    friend class TChangeRecordBuilder;

public:
    ui64 GetGroup() const override;
    ui64 GetStep() const override;
    ui64 GetTxId() const override;
    EKind GetKind() const override;

    bool IsValidJson(TString& error) const;

    void Serialize(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& record, TMemoryPool& pool) const;

    TConstArrayRef<TCell> GetKey(TMemoryPool& pool) const;
    TConstArrayRef<TCell> GetKey() const;

    void Accept(NChangeExchange::IVisitor& visitor) const override;
    void RewriteTxId(ui64 value) override;

    // Parses the complete snapshot in a CDC schema record. Unlike the row-data
    // parser this is fallible: malformed control records must put replication
    // into an error state, never terminate an actor process.
    bool TryGetSchemaChange(NKikimrReplication::TSchemaChange& schema, TString& error) const;

private:
    void ParseJsonBody();
    bool DecodeOperation(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& record,
        TMemoryPool& pool, TString& error) const;

    Ydb::Table::ChangefeedFormat::Format StreamFormat = Ydb::Table::ChangefeedFormat::FORMAT_JSON;
    NJson::TJsonValue JsonBody;
    NFormats::TJsonNumberTokens JsonNumbers;
    bool JsonParsed = false;
    TString JsonError;
    TLightweightSchema::TCPtr Schema;
    ui64 WriteTxId = 0;

    mutable TMaybe<TOwnedCellVec> Key;
    std::shared_ptr<NKikimrTxDataShard::TEvApplyReplicationChanges_TChange> InteroperableRow;

}; // TChangeRecord

class TChangeRecordBuilder: public NChangeExchange::TChangeRecordBuilder<TChangeRecord, TChangeRecordBuilder> {
public:
    using TBase::TBase;

    TSelf& WithSourceId(const TString& sourceId) {
        GetRecord()->SourceId = sourceId;
        return static_cast<TSelf&>(*this);
    }

    TSelf& WithStreamFormat(Ydb::Table::ChangefeedFormat::Format format) {
        GetRecord()->StreamFormat = format;
        return static_cast<TSelf&>(*this);
    }

    TSelf& WithSchema(TLightweightSchema::TCPtr schema) {
        GetRecord()->Schema = schema;
        return static_cast<TSelf&>(*this);
    }

    TIntrusivePtr<TChangeRecord> Build();

}; // TChangeRecordBuilder

}

Y_DECLARE_OUT_SPEC(inline, NKikimr::NReplication::NService::TChangeRecord, out, value) {
    return value.Out(out);
}
