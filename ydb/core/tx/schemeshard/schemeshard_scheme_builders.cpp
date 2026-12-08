#include "schemeshard_scheme_builders.h"
#include "schemeshard_export_helpers.h"

#include <ydb/core/tx/schemeshard/sql_backup/sql_backup.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/backup/common/workload_manager.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/sys_view_types.pb.h>
#include <ydb/core/ydb_convert/kesus_description.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/topic_description.h>
#include <ydb/library/backup/proto/proto.h>

#include <ydb/public/api/protos/ydb_coordination.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/control_plane.h>

#include <util/string/builder.h>

namespace NKikimr::NSchemeShard {

bool BuildTopicScheme(
    const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
    TString& scheme,
    TString& error)
{
    const auto& pathDesc = describeResult.GetPathDescription();
    if (!pathDesc.HasPersQueueGroup()) {
        error = "Path description does not contain a description of PersQueueGroup";
        return false;
    }

    const auto& topic = pathDesc.GetPersQueueGroup();
    Ydb::Topic::DescribeTopicResult descTopicResult;
    Ydb::StatusIds::StatusCode status;
    if (!FillTopicDescription(descTopicResult, topic, pathDesc.GetSelf(), Nothing(), status, error)) {
        return false;
    }

    Ydb::Topic::CreateTopicRequest request;
    NYdb::NTopic::TTopicDescription(std::move(descTopicResult)).SerializeTo(request);

    // Describe reports an effective total byte rate. Its other read rates come from stored quotas.
    const auto& partitionConfig = topic.GetPQTabletConfig().GetPartitionConfig();
    if (partitionConfig.HasReadSpeedInBytesPerSecond()) {
        request.set_partition_total_read_speed_bytes_per_second(partitionConfig.GetReadSpeedInBytesPerSecond());
    }

    return NYdb::NBackup::PrintProto(request, scheme);
}

bool BuildCoordinationNodeScheme(
    const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
    TString& scheme,
    TString& error)
{
    const auto& pathDesc = describeResult.GetPathDescription();
    if (!pathDesc.HasKesus()) {
        error = "Path description does not contain a description of Kesus";
        return false;
    }

    Ydb::Coordination::DescribeNodeResult nodeDescription;
    FillKesusDescription(nodeDescription, pathDesc.GetKesus(), pathDesc.GetSelf());

    Ydb::Coordination::CreateNodeRequest request;
    *request.mutable_config() = std::move(*nodeDescription.mutable_config());
    request.mutable_config()->clear_path();

    if (!NYdb::NBackup::PrintProto(request, scheme)) {
        error = "Cannot serialize coordination node configuration";
        return false;
    }
    return true;
}

bool BuildSysViewScheme(
    const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
    TString& scheme,
    TString& error)
{
    Ydb::Table::DescribeSystemViewResult describeSysViewResult;
    Ydb::StatusIds_StatusCode status;

    const auto& pathDescription = describeResult.GetPathDescription();
    const auto sysViewType = pathDescription.GetSysViewDescription().GetType();
    if (!NKikimrSysView::ESysViewType_IsValid(sysViewType)) {
        error = TStringBuilder() << "Unknown system view type: " << sysViewType;
        return false;
    }

    if (!FillSysViewDescription(describeSysViewResult, pathDescription, status, error)) {
        return false;
    }

    describeSysViewResult.clear_self();

    return NYdb::NBackup::PrintProto(describeSysViewResult, scheme);
}

bool BuildScheme(
    const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
    TString& scheme,
    const TString& databaseRoot,
    TString& error)
{
    const auto pathType = GetPathType(describeResult);

    switch (pathType) {
        case NKikimrSchemeOp::EPathTypeResourcePool: {
            const auto& description = describeResult.GetPathDescription();
            if (!description.HasResourcePoolDescription()) {
                error = "Missing resource pool description";
                return false;
            }
            scheme = NBackup::BuildResourcePoolQuery(description.GetResourcePoolDescription());
            return true;
        }
        case NKikimrSchemeOp::EPathTypePersQueueGroup:
            return BuildTopicScheme(describeResult, scheme, error);
        case NKikimrSchemeOp::EPathTypeKesus:
            return BuildCoordinationNodeScheme(describeResult, scheme, error);
        case NKikimrSchemeOp::EPathTypeView:
        case NKikimrSchemeOp::EPathTypeReplication:
        case NKikimrSchemeOp::EPathTypeTransfer:
        case NKikimrSchemeOp::EPathTypeExternalDataSource:
        case NKikimrSchemeOp::EPathTypeExternalTable:
            if (const auto* provider = AppData()->SqlBackupProvider) {
                return provider->BuildScheme(describeResult, scheme, databaseRoot, error);
            }
            error = "SQL object import/export is not supported by this SchemeShard build";
            return false;
        case NKikimrSchemeOp::EPathTypeSysView:
            return BuildSysViewScheme(describeResult, scheme, error);
        default:
            error = TStringBuilder() << "unsupported path type: " << pathType;
            return false;
    }
}

} // namespace NKikimr::NSchemeShard
