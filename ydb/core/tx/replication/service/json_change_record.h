#pragma once

#include "lightweight_schema.h"

#include <ydb/core/change_exchange/change_record.h>
#include <ydb/core/io_formats/json/json_number_tokens.h>
#include <ydb/core/scheme/scheme_tablecell.h>

#include <library/cpp/json/json_reader.h>

#include <util/generic/maybe.h>
#include <util/memory/pool.h>

namespace NKikimrTxDataShard {
    class TEvApplyReplicationChanges_TChange;
    class TEvApplyReplicationChanges_TUpdates;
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

    void Serialize(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& record, TMemoryPool& pool) const;

    TConstArrayRef<TCell> GetKey(TMemoryPool& pool) const;
    TConstArrayRef<TCell> GetKey() const;

    void Accept(NChangeExchange::IVisitor& visitor) const override;
    void RewriteTxId(ui64 value) override;

private:
    void ParseJsonBody();
    bool TransformValue(NKikimrTxDataShard::TEvApplyReplicationChanges_TUpdates& to, TStringBuf section,
        TMemoryPool& pool, TString& error) const;

    NJson::TJsonValue JsonBody;
<<<<<<< HEAD
=======
    NFormats::TJsonNumberTokens JsonNumbers;
    bool JsonParsed = false;
    TString JsonError;
>>>>>>> d9424b00c57 (Preserve numeric literals in Json columns during CDC and replication (#62523))
    TLightweightSchema::TCPtr Schema;
    ui64 WriteTxId = 0;

    mutable TMaybe<TOwnedCellVec> Key;

}; // TChangeRecord

class TChangeRecordBuilder: public NChangeExchange::TChangeRecordBuilder<TChangeRecord, TChangeRecordBuilder> {
public:
    using TBase::TBase;

    static bool ParseJsonBody(TStringBuf body, NJson::TJsonValue& json, TString& error);

    TSelf& WithSourceId(const TString& sourceId) {
        GetRecord()->SourceId = sourceId;
        return static_cast<TSelf&>(*this);
    }

<<<<<<< HEAD
    template <typename T>
    TSelf& WithBody(T&& body) {
        TString error;
        auto res = ParseJsonBody(body, GetRecord()->JsonBody, error);
        Y_ABORT_UNLESS(res, "%s", error.c_str());
        return static_cast<TBase*>(this)->WithBody(std::forward<T>(body));
    }

=======
>>>>>>> d9424b00c57 (Preserve numeric literals in Json columns during CDC and replication (#62523))
    TSelf& WithSchema(TLightweightSchema::TCPtr schema) {
        GetRecord()->Schema = schema;
        return static_cast<TSelf&>(*this);
    }

<<<<<<< HEAD
=======
    TIntrusivePtr<TChangeRecord> Build() {
        auto record = TBase::Build();
        record->ParseJsonBody();
        return record;
    }

>>>>>>> d9424b00c57 (Preserve numeric literals in Json columns during CDC and replication (#62523))
}; // TChangeRecordBuilder

}

Y_DECLARE_OUT_SPEC(inline, NKikimr::NReplication::NService::TChangeRecord, out, value) {
    return value.Out(out);
}
