#include "helpers.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/type_switcher.h>

#include <ydb/public/api/protos/ydb_scheme.pb.h>

namespace NYdb::inline Dev {
namespace NScheme {

ESchemeEntryType ConvertProtoEntryType(::Ydb::Scheme::Entry::Type entry) {
    switch (entry) {
    case ::Ydb::Scheme::Entry::DIRECTORY:
        return ESchemeEntryType::Directory;
    case ::Ydb::Scheme::Entry::TABLE:
        return ESchemeEntryType::Table;
    case ::Ydb::Scheme::Entry::COLUMN_TABLE:
        return ESchemeEntryType::ColumnTable;
    case ::Ydb::Scheme::Entry::PERS_QUEUE_GROUP:
        return ESchemeEntryType::PqGroup;
    case ::Ydb::Scheme::Entry::DATABASE:
        return ESchemeEntryType::SubDomain;
    case ::Ydb::Scheme::Entry::RTMR_VOLUME:
        return ESchemeEntryType::RtmrVolume;
    case ::Ydb::Scheme::Entry::BLOCK_STORE_VOLUME:
        return ESchemeEntryType::BlockStoreVolume;
    case ::Ydb::Scheme::Entry::COORDINATION_NODE:
        return ESchemeEntryType::CoordinationNode;
    case ::Ydb::Scheme::Entry::SOLOMON_VOLUME:
        return ESchemeEntryType::SolomonVolume;
    case ::Ydb::Scheme::Entry::SEQUENCE:
        return ESchemeEntryType::Sequence;
    case ::Ydb::Scheme::Entry::REPLICATION:
        return ESchemeEntryType::Replication;
    case ::Ydb::Scheme::Entry::TOPIC:
        return ESchemeEntryType::Topic;
    case ::Ydb::Scheme::Entry::COLUMN_STORE:
        return ESchemeEntryType::ColumnStore;
    case ::Ydb::Scheme::Entry::EXTERNAL_TABLE:
        return ESchemeEntryType::ExternalTable;
    case ::Ydb::Scheme::Entry::EXTERNAL_DATA_SOURCE:
        return ESchemeEntryType::ExternalDataSource;
    case ::Ydb::Scheme::Entry::VIEW:
        return ESchemeEntryType::View;
    case ::Ydb::Scheme::Entry::RESOURCE_POOL:
        return ESchemeEntryType::ResourcePool;
    case ::Ydb::Scheme::Entry::BACKUP_COLLECTION:
        return ESchemeEntryType::BackupCollection;
    case ::Ydb::Scheme::Entry::SYS_VIEW:
        return ESchemeEntryType::SysView;
    case ::Ydb::Scheme::Entry::TRANSFER:
        return ESchemeEntryType::Transfer;
    case ::Ydb::Scheme::Entry::STREAMING_QUERY:
        return ESchemeEntryType::StreamingQuery;
    case ::Ydb::Scheme::Entry::SECRET:
        return ESchemeEntryType::Secret;
    default:
        return ESchemeEntryType::Unknown;
    }
}

::Ydb::Scheme::Entry::Type SchemeEntryTypeToProto(ESchemeEntryType type) {
    switch (type) {
    case ESchemeEntryType::Directory:
        return ::Ydb::Scheme::Entry::DIRECTORY;
    case ESchemeEntryType::Table:
        return ::Ydb::Scheme::Entry::TABLE;
    case ESchemeEntryType::ColumnTable:
        return ::Ydb::Scheme::Entry::COLUMN_TABLE;
    case ESchemeEntryType::PqGroup:
        return ::Ydb::Scheme::Entry::PERS_QUEUE_GROUP;
    case ESchemeEntryType::SubDomain:
        return ::Ydb::Scheme::Entry::DATABASE;
    case ESchemeEntryType::RtmrVolume:
        return ::Ydb::Scheme::Entry::RTMR_VOLUME;
    case ESchemeEntryType::BlockStoreVolume:
        return ::Ydb::Scheme::Entry::BLOCK_STORE_VOLUME;
    case ESchemeEntryType::CoordinationNode:
        return ::Ydb::Scheme::Entry::COORDINATION_NODE;
    case ESchemeEntryType::SolomonVolume:
        return ::Ydb::Scheme::Entry::SOLOMON_VOLUME;
    case ESchemeEntryType::Sequence:
        return ::Ydb::Scheme::Entry::SEQUENCE;
    case ESchemeEntryType::Replication:
        return ::Ydb::Scheme::Entry::REPLICATION;
    case ESchemeEntryType::Topic:
        return ::Ydb::Scheme::Entry::TOPIC;
    case ESchemeEntryType::ColumnStore:
        return ::Ydb::Scheme::Entry::COLUMN_STORE;
    case ESchemeEntryType::ExternalTable:
        return ::Ydb::Scheme::Entry::EXTERNAL_TABLE;
    case ESchemeEntryType::ExternalDataSource:
        return ::Ydb::Scheme::Entry::EXTERNAL_DATA_SOURCE;
    case ESchemeEntryType::View:
        return ::Ydb::Scheme::Entry::VIEW;
    case ESchemeEntryType::ResourcePool:
        return ::Ydb::Scheme::Entry::RESOURCE_POOL;
    case ESchemeEntryType::BackupCollection:
        return ::Ydb::Scheme::Entry::BACKUP_COLLECTION;
    case ESchemeEntryType::SysView:
        return ::Ydb::Scheme::Entry::SYS_VIEW;
    case ESchemeEntryType::Transfer:
        return ::Ydb::Scheme::Entry::TRANSFER;
    case ESchemeEntryType::StreamingQuery:
        return ::Ydb::Scheme::Entry::STREAMING_QUERY;
    case ESchemeEntryType::Secret:
        return ::Ydb::Scheme::Entry::SECRET;
    case ESchemeEntryType::Unknown:
    default:
        return ::Ydb::Scheme::Entry::TYPE_UNSPECIFIED;
    }
}

void SchemeEntryToProto(const TSchemeEntry& entry, ::Ydb::Scheme::Entry* proto) {
    proto->set_name(TStringType{entry.Name});
    proto->set_owner(TStringType{entry.Owner});
    proto->set_type(SchemeEntryTypeToProto(entry.Type));
    proto->set_size_bytes(entry.SizeBytes);
    auto& timestamp = *proto->mutable_created_at();
    timestamp.set_plan_step(entry.CreatedAt.PlanStep);
    timestamp.set_tx_id(entry.CreatedAt.TxId);
    for (const auto& permission : entry.Permissions) {
        permission.SerializeTo(*proto->add_permissions());
    }
    for (const auto& permission : entry.EffectivePermissions) {
        permission.SerializeTo(*proto->add_effective_permissions());
    }
}

} // namespace NScheme
} // namespace NYdb
