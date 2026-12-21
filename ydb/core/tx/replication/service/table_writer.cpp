#include "base_table_writer.h"
#include "binary_change_record.h"
#include "json_change_record.h"
#include "table_writer.h"

#include <ydb/core/change_exchange/resolve_partition.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/library/aclib/user_context.h>

namespace NKikimr::NReplication::NService {

class TParser: public IChangeRecordParser {
    TLightweightSchema::TCPtr Schema;

public:
    void SetSchema(TLightweightSchema::TCPtr schema) override {
        Schema = schema;
    }

    TChangeRecord::TPtr Parse(const TString& source, ui64 id, TString&& body) override {
        return TChangeRecordBuilder()
            .WithSourceId(source)
            .WithOrder(id)
            .WithBody(std::move(body))
            .WithSchema(Schema)
            .Build();
    }

    ESchemaChangeResult ParseSchemaChange(const NChangeExchange::IChangeRecord& record,
            NKikimrReplication::TSchemaChange& schema, TString& error) const override
    {
        const auto& jsonRecord = static_cast<const TChangeRecord&>(record);

        if (!jsonRecord.IsValidJson(error)) {
            return ESchemaChangeResult::Error;
        }

        if (jsonRecord.GetKind() != NChangeExchange::IChangeRecord::EKind::CdcSchemaChange) {
            return ESchemaChangeResult::NotSchemaChange;
        }

        if (!jsonRecord.TryGetSchemaChange(schema, error)) {
            return ESchemaChangeResult::Error;
        }

        return ESchemaChangeResult::SchemaChange;
    }
};

class TBinaryParser final: public IChangeRecordParser {
    TLightweightSchema::TCPtr Schema;
    const bool Consistent;

public:
    explicit TBinaryParser(EWriteMode mode)
        : Consistent(mode == EWriteMode::Consistent)
    {}

    void SetSchema(TLightweightSchema::TCPtr schema) override {
        Schema = std::move(schema);
    }

    TBinaryChangeRecord::TPtr Parse(const TString& source, ui64 id, TString&& body) override {
        return MakeIntrusive<TBinaryChangeRecord>(source, id, std::move(body), *Schema, Consistent);
    }

    ESchemaChangeResult ParseSchemaChange(const NChangeExchange::IChangeRecord& record,
            NKikimrReplication::TSchemaChange& schema, TString& error) const override
    {
        const auto& binary = static_cast<const TBinaryChangeRecord&>(record);
        if (binary.GetError()) {
            error = binary.GetError();
            return ESchemaChangeResult::Error;
        }
        if (binary.GetKind() != NChangeExchange::IChangeRecord::EKind::CdcSchemaChange) {
            return ESchemaChangeResult::NotSchemaChange;
        }
        schema.CopyFrom(binary.GetSchemaChange());
        return ESchemaChangeResult::SchemaChange;
    }
};

class TSerializer: public IChangeRecordSerializer {
    class TVisitor: public NChangeExchange::TBaseVisitor {
        TMemoryPool& MemoryPool;
        NKikimrTxDataShard::TEvApplyReplicationChanges::TChange& Record;

    public:
        explicit TVisitor(TMemoryPool& pool, NKikimrTxDataShard::TEvApplyReplicationChanges::TChange& record)
            : MemoryPool(pool)
            , Record(record)
        {
        }

        void Visit(const TChangeRecord& record) override {
            record.Serialize(Record, MemoryPool);
        }

        void Visit(const TBinaryChangeRecord& record) override {
            record.Serialize(Record);
        }
    };

    TMemoryPool MemoryPool;

public:
    TSerializer()
        : MemoryPool(256)
    {
    }

    THolder<IChangeRecordSerializer> Clone() const override {
        return MakeHolder<TSerializer>();
    }

    void Serialize(TChangeRecord::TPtr in, NKikimrTxDataShard::TEvApplyReplicationChanges::TChange& out) override {
        TVisitor visitor(MemoryPool, out);
        in->Accept(visitor);
        MemoryPool.Clear();
    }
};

class TPartitionResolver final: public NChangeExchange::TBasePartitionResolver {
public:
    TPartitionResolver(const NKikimr::TKeyDesc& keyDesc)
        : KeyDesc(keyDesc)
    {
    }

    void Visit(const TChangeRecord& record) override {
        SetPartitionId(NChangeExchange::ResolveSchemaBoundaryPartitionId(KeyDesc, record.GetKey()));
    }

    void Visit(const TBinaryChangeRecord& record) override {
        SetPartitionId(NChangeExchange::ResolveSchemaBoundaryPartitionId(KeyDesc, record.GetKey()));
    }

private:
    const NKikimr::TKeyDesc& KeyDesc;
};

IActor* CreateLocalTableWriter(const TString& database, const TPathId& tablePathId, EWriteMode mode, const NKikimrReplication::TLocalTableWriterSettings* settings) {
    auto createResolverFn = [](const NKikimr::TKeyDesc& keyDesc) {
        return new TPartitionResolver(keyDesc);
    };

    if (settings && settings->HasBinarySourceSchema()) {
        return CreateLocalTableWriter(database, tablePathId, MakeHolder<TBinaryParser>(mode), MakeHolder<TSerializer>(), createResolverFn, mode, settings);
    }
    return CreateLocalTableWriter(database, tablePathId, MakeHolder<TParser>(), MakeHolder<TSerializer>(), createResolverFn, mode, settings);
}

} // namespace NKikimr::NReplication::NService
