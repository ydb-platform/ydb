#include "base_table_writer.h"
#include "json_change_record.h"
#include "table_writer.h"

#include <ydb/core/change_exchange/resolve_partition.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

namespace NKikimr::NReplication::NService {

class TParser: public IChangeRecordParser {
    const Ydb::Table::ChangefeedFormat::Format StreamFormat;
    TLightweightSchema::TCPtr Schema;

public:
    explicit TParser(Ydb::Table::ChangefeedFormat::Format format)
        : StreamFormat(format)
    {}

    void SetSchema(TLightweightSchema::TCPtr schema) override {
        Schema = schema;
    }

    TChangeRecord::TPtr Parse(const TString& source, ui64 id, TString&& body) override {
        return TChangeRecordBuilder()
            .WithStreamFormat(StreamFormat)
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

        if (!IsControlRecord(jsonRecord.GetKind())) {
            return ESchemaChangeResult::NotSchemaChange;
        }

        if (!jsonRecord.TryGetSchemaChange(schema, error)) {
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

    const auto format = settings ? settings->GetStreamFormat() : Ydb::Table::ChangefeedFormat::FORMAT_JSON;
    return CreateLocalTableWriter(database, tablePathId, MakeHolder<TParser>(format), MakeHolder<TSerializer>(), createResolverFn, mode, settings);
}

} // namespace NKikimr::NReplication::NService
