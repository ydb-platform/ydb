#include "metadata_initializers.h"
#include "partition_chooser.h"

#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/library/aclib/aclib.h>

#include <util/string/builder.h>
#include <util/string/subst.h>

namespace NKikimr::NGRpcProxy::V1 {

using namespace NMetadata;

void TSrcIdMetaInitializer::DoPrepare(NInitializer::IInitializerInput::TPtr controller) const {
    TVector<NInitializer::ITableModifier::TPtr> result;
    auto tablePath = TSrcIdMetaInitManager::GetInstant()->GetStorageTablePath();
    {
        Ydb::Table::CreateTableRequest request;
        request.set_session_id("");
        request.set_path(tablePath);
        request.add_primary_key("Hash");
        request.add_primary_key("Topic");
        request.add_primary_key("ProducerId");
        {
            auto& column = *request.add_columns();
            column.set_name("Hash");
            column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT64);
        }
        {
            auto& column = *request.add_columns();
            column.set_name("Topic");
            column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UTF8);
        }
        {
            auto& column = *request.add_columns();
            column.set_name("ProducerId");
            column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UTF8);
        }
        {
            auto& column = *request.add_columns();
            column.set_name("AccessTime");
            column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT64);
        }
        {
            auto& column = *request.add_columns();
            column.set_name("CreateTime");
            column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT64);
        }
        {
            auto& column = *request.add_columns();
            column.set_name("Partition");
            column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT32);
        }
        {
            auto* partSettings = request.mutable_partitioning_settings();
            partSettings->add_partition_by("Hash");
            partSettings->set_partitioning_by_size(Ydb::FeatureFlag::ENABLED);
            partSettings->set_partitioning_by_load(Ydb::FeatureFlag::DISABLED);
            partSettings->set_max_partitions_count(1000);
        }
        {
            auto* ttlSettings = request.mutable_ttl_settings();
            auto* columnTtl = ttlSettings->mutable_value_since_unix_epoch();
            columnTtl->set_column_name("AccessTime");
            columnTtl->set_expire_after_seconds(1382400); // 16 days
            columnTtl->set_column_unit(Ydb::Table::ValueSinceUnixEpochModeSettings::UNIT_MILLISECONDS);
        }

        result.emplace_back(new NInitializer::TGenericTableModifier<NRequest::TDialogCreateTable>(request, "create"));

        {
            Ydb::Table::AlterTableRequest request;
            request.set_session_id("");
            request.set_path(tablePath);

            {
                auto& column = *request.add_add_columns();
                column.set_name("SeqNo");
                column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT64);
            }

            result.emplace_back(new NInitializer::TGenericTableModifier<NRequest::TDialogAlterTable>(request, "add_column_SeqNo"));
        }

        {
            Ydb::Table::AlterTableRequest request;
            request.set_session_id("");
            request.set_path(tablePath);
            request.mutable_alter_partitioning_settings()->set_min_partitions_count(50);
            request.mutable_alter_partitioning_settings()->set_partitioning_by_load(::Ydb::FeatureFlag_Status::FeatureFlag_Status_ENABLED);

            result.emplace_back(new NInitializer::TGenericTableModifier<NRequest::TDialogAlterTable>(request, "enable_autopartitioning_by_load"));
        }
    }
    result.emplace_back(NInitializer::TACLModifierConstructor::GetReadOnlyModifier(tablePath, "acl"));
    controller->OnPreparationFinished(result);
}

} // namespace NKikimr::NGRpcProxy::V1

namespace NKikimr::NPQ {

void SetLocalSourceIdMetaPermissions(const TString& database, const NActors::TActorContext& ctx) {
    Ydb::Scheme::ModifyPermissionsRequest request;
    request.set_path(database + "/.metadata/SourceIdMeta2");
    request.set_clear_permissions(true);
    request.set_interrupt_inheritance(true);
    request.add_actions()->set_change_owner(NACLib::TSystemUsers::Metadata().GetUserSID());
    auto* grant = request.add_actions()->mutable_grant();
    const auto& allUsers = AppData(ctx)->AllAuthenticatedUsers;
    grant->set_subject(allUsers ? allUsers : "USERS");
    grant->add_permission_names("ydb.tables.read");
    grant->add_permission_names("ydb.deprecated.describe_schema");

    using TRpc = NGRpcService::TGrpcRequestOperationCall<
        Ydb::Scheme::ModifyPermissionsRequest, Ydb::Scheme::ModifyPermissionsResponse>;
    auto* actorSystem = ctx.ActorSystem();
    const auto recipient = ctx.SelfID;
    auto future = NRpcService::DoLocalRpc<TRpc>(std::move(request), database,
        NACLib::TSystemUsers::Metadata().SerializeAsString(), actorSystem, true);
    future.Subscribe([actorSystem, recipient](const NThreading::TFuture<Ydb::Scheme::ModifyPermissionsResponse>& result) {
        if (result.HasException()) {
            actorSystem->Send(recipient, new TEvPartitionChooser::TEvLocalTablePermissionsSet(
                Ydb::StatusIds::INTERNAL_ERROR, "ModifyPermissions failed with an exception"));
            return;
        }
        const auto& operation = result.GetValue().operation();
        actorSystem->Send(recipient, new TEvPartitionChooser::TEvLocalTablePermissionsSet(
            operation.status(), operation.status() == Ydb::StatusIds::SUCCESS ? TString{} : operation.DebugString()));
    });
}

TString GetCreateLocalSourceIdMetaQuery(const TString& database) {
    TString path = database + "/.metadata/SourceIdMeta2";
    SubstGlobal(path, "`", "``");
    return TStringBuilder() << "--!syntax_v1\nCREATE TABLE IF NOT EXISTS `" << path << R"(` (
        Hash Uint32,
        Topic Utf8,
        SourceId Utf8,
        Partition Uint32,
        CreateTime Uint64,
        AccessTime Uint64,
        SeqNo Uint64,
        PRIMARY KEY (Hash, SourceId, Topic)
    ) WITH (
        TTL = Interval("P16D") ON AccessTime AS MILLISECONDS,
        AUTO_PARTITIONING_BY_SIZE = ENABLED,
        AUTO_PARTITIONING_BY_LOAD = ENABLED,
        AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 1000
    );)";
}

} // namespace NKikimr::NPQ
