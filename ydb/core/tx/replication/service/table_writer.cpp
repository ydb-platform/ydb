#include "base_table_writer.h"
#include "binary_change_record.h"
#include "json_change_record.h"
#include "table_writer.h"

#include <ydb/core/change_exchange/resolve_partition.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/library/aclib/user_context.h>

namespace NKikimr::NReplication::NService {

class TParser: public IChangeRecordParser {
    TLightweightSchema::TCPtr Schema;
    const bool Binary;
    const bool RequireVirtualTimestamps;

public:
    TParser(EWriteMode mode, const NKikimrReplication::TLocalTableWriterSettings* settings)
        : Binary(settings && settings->GetBinaryCdc())
        , RequireVirtualTimestamps(mode == EWriteMode::Consistent || (settings && settings->GetIndexBuild()))
    {}

    void SetSchema(TLightweightSchema::TCPtr schema) override {
        Schema = schema;
    }

    TChangeRecord::TPtr Parse(const TString& source, ui64 id, TString&& body) override {
        if (Binary) {
            return MakeIntrusive<TBinaryChangeRecord>(source, id, std::move(body), *Schema, RequireVirtualTimestamps);
        }
        return TChangeRecordBuilder()
            .WithSourceId(source)
            .WithOrder(id)
            .WithBody(std::move(body))
            .WithSchema(Schema)
            .Build();
    }

    ESchemaChangeResult ParseSchemaChange(const NChangeExchange::IChangeRecord& record,
            NKikimrReplication::TSchemaChange& schemaChange, TString& error) const override
    {
        if (Binary) {
            const auto& binary = static_cast<const TBinaryChangeRecord&>(record);
            if (!binary.Validate(*Schema, schemaChange, error)) {
                return ESchemaChangeResult::Error;
            }
            return IsControlRecord(binary.GetKind())
                ? ESchemaChangeResult::SchemaChange : ESchemaChangeResult::NotSchemaChange;
        }
        const auto& jsonRecord = static_cast<const TChangeRecord&>(record);

        if (!jsonRecord.IsValidJson(error)) {
            return ESchemaChangeResult::Error;
        }

        if (!IsControlRecord(jsonRecord.GetKind())) {
            return ESchemaChangeResult::NotSchemaChange;
        }

        if (!jsonRecord.TryGetSchemaChange(schemaChange, error)) {
            return ESchemaChangeResult::Error;
        }

        return ESchemaChangeResult::SchemaChange;
    }

private:
    static bool IsControlRecord(TChangeRecord::EKind kind) {
        switch (kind) {
            case TChangeRecord::EKind::CdcSchemaChange:
            case TChangeRecord::EKind::CdcChecksumCheckpoint:
            case TChangeRecord::EKind::CdcChecksumResult:
                return true;
            default:
                return false;
        }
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

        void Visit(const TBinaryChangeRecord& record) override {
            record.Serialize(Record);
        }

        void Visit(const TChangeRecord& record) override {
            record.Serialize(Record, MemoryPool);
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

    void Visit(const TBinaryChangeRecord& record) override {
        SetPartitionId(NChangeExchange::ResolveSchemaBoundaryPartitionId(KeyDesc, record.GetKey()));
    }

    void Visit(const TChangeRecord& record) override {
        SetPartitionId(NChangeExchange::ResolveSchemaBoundaryPartitionId(KeyDesc, record.GetKey()));
    }

private:
    const NKikimr::TKeyDesc& KeyDesc;
};

IActor* CreateLocalTableWriter(const TString& database, const TPathId& tablePathId, EWriteMode mode, const NKikimrReplication::TLocalTableWriterSettings* settings) {
    auto createResolverFn = [](const NKikimr::TKeyDesc& keyDesc) {
        return new TPartitionResolver(keyDesc);
    };

    return CreateLocalTableWriter(database, tablePathId, MakeHolder<TParser>(mode, settings), MakeHolder<TSerializer>(), createResolverFn, mode, settings);
}

} // namespace NKikimr::NReplication::NService
