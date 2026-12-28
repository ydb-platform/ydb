#include "generated_columns/generated_column_constraint.h"
#include "yql_kikimr_provider_impl.h"

#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/kmeans_clusters.h>
#include <ydb/core/docapi/traits.h>
#include <ydb/core/kqp/provider/external_table_validation.h>
#include <ydb/core/kqp/gateway/utils/scheme_helpers.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/provider/yql_kikimr_results.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/local_indexes/bloom/const.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/helper/index_defaults.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/misc/misc.h>
#include <ydb/core/ydb_convert/ydb_convert.h>
#include <ydb/core/util/proto_duration.h>
#include <ydb/library/ydb_issue/proto/issue_id.pb.h>
#include <ydb/library/yql/dq/tasks/dq_task_program.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <yql/essentials/core/peephole_opt/yql_opt_peephole_physical.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/type_ann/type_ann_core.h>
#include <yql/essentials/core/yql_execution.h>
#include <yql/essentials/core/yql_graph_transformer.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/providers/common/mkql/yql_provider_mkql.h>
#include <yql/essentials/providers/common/mkql/yql_type_mkql.h>
#include <yql/essentials/providers/result/expr_nodes/yql_res_expr_nodes.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/utils/log/log.h>

#include <library/cpp/threading/future/core/coroutine_traits.h>

#include <type_traits>

namespace NYql {

namespace {

using namespace NNodes;
using namespace NCommon;
using namespace NThreading;

namespace {
    NThreading::TFuture<IKikimrGateway::TGenericResult> CreateDummySuccess() {
        IKikimrGateway::TGenericResult result;
        result.SetSuccess();
        return NThreading::MakeFuture(result);
    }

    bool EnsureNotPrepare(const TString featureName, TPositionHandle pos, const TKikimrQueryContext& queryCtx,
        TExprContext& ctx)
    {
        if (queryCtx.PrepareOnly && !queryCtx.SuppressDdlChecks) {
            ctx.AddError(TIssue(ctx.GetPosition(pos), TStringBuilder()
                << "'" << featureName << "' not supported in query prepare mode."));
            return false;
        }

        return true;
    }

    void FillExecDataQueryAst(TKiExecDataQuery exec, const TString& ast, TExprContext& ctx) {
        auto astNode = Build<TCoAtom>(ctx, exec.Pos())
            .Value(ast)
            .Done();

        astNode.Ptr()->SetTypeAnn(ctx.MakeType<TUnitExprType>());
        astNode.Ptr()->SetState(TExprNode::EState::ConstrComplete);
        exec.Ptr()->ChildRef(TKiExecDataQuery::idx_Ast) = astNode.Ptr();
    }

    TModifyPermissionsSettings ParsePermissionsSettings(TKiModifyPermissions modifyPermissions) {
        TModifyPermissionsSettings permissionsSettings;

        TString action = modifyPermissions.Action().StringValue();
        if (action == "grant") {
            permissionsSettings.Action = TModifyPermissionsSettings::EAction::Grant;
        } else if (action == "revoke") {
            permissionsSettings.Action = TModifyPermissionsSettings::EAction::Revoke;
        }

        for (auto atom : modifyPermissions.Permissions()) {
            const TString permission = atom.Cast<TCoAtom>().StringValue();
            if (permission == "all_privileges") {
                if (permissionsSettings.Action == TModifyPermissionsSettings::EAction::Grant) {
                    permissionsSettings.Permissions.insert("ydb.generic.full");
                } else if (permissionsSettings.Action == TModifyPermissionsSettings::EAction::Revoke) {
                    permissionsSettings.Permissions.clear();
                    permissionsSettings.IsPermissionsClear = true;
                    break;
                }
                continue;
            }
            permissionsSettings.Permissions.insert(NKikimr::ConvertShortYdbPermissionNameToFullYdbPermissionName(permission));
        }

        for (auto atom : modifyPermissions.Paths()) {
            permissionsSettings.Paths.insert(atom.Cast<TCoAtom>().StringValue());
        }

        for (auto atom : modifyPermissions.Roles()) {
            permissionsSettings.Roles.insert(atom.Cast<TCoAtom>().StringValue());
        }
        return permissionsSettings;
    }

    bool ParseInteger(const TMaybeNode<TExprBase>& value, ui64& extracted) {
        if (!value.Maybe<TCoIntegralCtor>()) {
            return false;
        }
        bool hasSign;
        bool isSigned;
        ExtractIntegralValue(value.Ref(), false, hasSign, isSigned, extracted);
        if (hasSign || extracted == 0) {
            return false;
        }
        return true;
    }

    TAlterDatabaseSettings ParseAlterDatabaseSettings(TKiAlterDatabase alterDatabase) {
        TAlterDatabaseSettings alterDatabaseSettings;
        YQL_ENSURE(alterDatabase.DatabasePath().Value().size() > 0);
        alterDatabaseSettings.DatabasePath = alterDatabase.DatabasePath().Value();
        auto& schemeLimits = alterDatabaseSettings.SchemeLimits;

        for (auto setting : alterDatabase.Settings()) {
            const auto& name = setting.Name().Value();

            if (name == "owner") {
                alterDatabaseSettings.Owner = setting.Value().Cast<TCoAtom>().StringValue();
            }
            if (name == "MAX_SHARDS") {
                ui64 value;
                YQL_ENSURE(ParseInteger(setting.Value(), value));
                if (!schemeLimits) {
                    schemeLimits.emplace();
                }
                schemeLimits->SetMaxShards(value);
            }
            if (name == "MAX_SHARDS_IN_PATH") {
                ui64 value;
                YQL_ENSURE(ParseInteger(setting.Value(), value));
                if (!schemeLimits) {
                    schemeLimits.emplace();
                }
                schemeLimits->SetMaxShardsInPath(value);
            }
            if (name == "MAX_PATHS") {
                ui64 value;
                YQL_ENSURE(ParseInteger(setting.Value(), value));
                if (!schemeLimits) {
                    schemeLimits.emplace();
                }
                schemeLimits->SetMaxPaths(value);
            }
            if (name == "MAX_CHILDREN_IN_DIR") {
                ui64 value;
                YQL_ENSURE(ParseInteger(setting.Value(), value));
                if (!schemeLimits) {
                    schemeLimits.emplace();
                }
                schemeLimits->SetMaxChildrenInDir(value);
            }
            if (name == "TABLES_METRICS_LEVEL") {
                NKikimrSchemeOp::TTableDetailedMetricsSettings::EMetricsLevel metricsLevel;
                TString error;
                YQL_ENSURE(ParseDatabaseTablesMetricsLevel(
                    setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value(), metricsLevel, error), << error);
                alterDatabaseSettings.TablesMetricsLevel = metricsLevel;
            }
        }

        return alterDatabaseSettings;
    }

    TTruncateTableSettings ParseTruncateTableSettings(TKiTruncateTable truncateTable) {
        TTruncateTableSettings truncateTableSettings;
        truncateTableSettings.TablePath = truncateTable.TablePath().Value();
        for (const auto& setting : truncateTable.Settings()) {
            if (setting.Name().Value() == "UNSAFE") {
                truncateTableSettings.Unsafe =
                    setting.Value().Cast<TCoBool>().Literal().Value() == "true";
            }
        }
        return truncateTableSettings;
    }

    TCreateUserSettings ParseCreateUserSettings(TKiCreateUser createUser) {
        TCreateUserSettings createUserSettings;
        createUserSettings.UserName = TString(createUser.UserName());
        createUserSettings.CanLogin = true;

        for (auto setting : createUser.Settings()) {
            const auto& name = setting.Name().Value();
            if (name == "password") {
                createUserSettings.Password = setting.Value().Cast<TCoAtom>().StringValue();
            } else if (name == "nullPassword") {
                // Default value
            } else if (name == "passwordEncrypted") {
                // PasswordEncrypted is never used
            } else if (name == "hash") {
                createUserSettings.HashedPassword = setting.Value().Cast<TCoAtom>().StringValue();
            } else if (name == "login") {
                createUserSettings.CanLogin = true;
            } else if (name == "noLogin") {
                createUserSettings.CanLogin = false;
            } else {
                YQL_ENSURE(false);
            }
        }
        return createUserSettings;
    }

    TAlterUserSettings ParseAlterUserSettings(TKiAlterUser alterUser) {
        TAlterUserSettings alterUserSettings;
        alterUserSettings.UserName = TString(alterUser.UserName());

        for (auto setting : alterUser.Settings()) {
            const auto& name = setting.Name().Value();
            if (name == "password") {
                alterUserSettings.Password = setting.Value().Cast<TCoAtom>().StringValue();
            } else if (name == "nullPassword") {
                alterUserSettings.Password = TString();
            } else if (name == "passwordEncrypted") {
                // PasswordEncrypted is never used
            } else if (name == "hash") {
                alterUserSettings.HashedPassword = setting.Value().Cast<TCoAtom>().StringValue();
            } else if (name == "login") {
                alterUserSettings.CanLogin = true;
            } else if (name == "noLogin") {
                alterUserSettings.CanLogin = false;
            } else {
                YQL_ENSURE(false);
            }
        }
        return alterUserSettings;
    }

    TDropUserSettings ParseDropUserSettings(TKiDropUser dropUser) {
        TDropUserSettings dropUserSettings;
        dropUserSettings.UserName = TString(dropUser.UserName());
        dropUserSettings.MissingOk = (dropUser.MissingOk().Value() == "1");
        return dropUserSettings;
    }

    TCreateGroupSettings ParseCreateGroupSettings(TKiCreateGroup createGroup) {
        TCreateGroupSettings createGroupSettings;
        createGroupSettings.GroupName = TString(createGroup.GroupName());

        for (auto role : createGroup.Roles()) {
            createGroupSettings.Roles.push_back(role.Cast<TCoAtom>().StringValue());
        }
        return createGroupSettings;
    }

    TAlterGroupSettings ParseAlterGroupSettings(TKiAlterGroup alterGroup) {
        TAlterGroupSettings alterGroupSettings;
        alterGroupSettings.GroupName = TString(alterGroup.GroupName());

        TString action = TString(alterGroup.Action());
        if (action == "addUsersToGroup") {
            alterGroupSettings.Action = TAlterGroupSettings::EAction::AddRoles;
        } else if (action == "dropUsersFromGroup") {
            alterGroupSettings.Action = TAlterGroupSettings::EAction::RemoveRoles;
        }

        for (auto role : alterGroup.Roles()) {
            alterGroupSettings.Roles.push_back(role.Cast<TCoAtom>().StringValue());
        }
        return alterGroupSettings;
    }

    TRenameGroupSettings ParseRenameGroupSettings(TKiRenameGroup renameGroup) {
        TRenameGroupSettings renameGroupSettings;
        renameGroupSettings.GroupName = TString(renameGroup.GroupName());
        renameGroupSettings.NewName = TString(renameGroup.NewName());
        return renameGroupSettings;
    }

    TDropGroupSettings ParseDropGroupSettings(TKiDropGroup dropGroup) {
        TDropGroupSettings dropGroupSettings;
        dropGroupSettings.GroupName = TString(dropGroup.GroupName());
        dropGroupSettings.MissingOk = (dropGroup.MissingOk().Value() == "1");
        return dropGroupSettings;
    }

    TCreateTableStoreSettings ParseCreateTableStoreSettings(TKiCreateTable create, const TKikimrTableMetadata& meta) {
        TCreateTableStoreSettings out;
        out.TableStore = TString(create.Table());
        out.ShardsCount = meta.TableSettings.MinPartitions ? *meta.TableSettings.MinPartitions : 0;
        out.Columns = meta.Columns;
        out.ColumnOrder = meta.ColumnOrder;
        out.KeyColumnNames = meta.KeyColumnNames;
        out.ColumnFamilies = meta.ColumnFamilies;
        out.Tiers = meta.Tiers;
        return out;
    }

    TCreateExternalTableSettings ParseCreateExternalTableSettings(TKiCreateTable create, const TTableSettings& settings) {
        TCreateExternalTableSettings out;
        out.ExternalTable = TString(create.Table());

        for (auto item : create.Columns()) {
            auto columnTuple = item.Cast<TExprList>();
            auto nameNode = columnTuple.Item(0).Cast<TCoAtom>();
            auto typeNode = columnTuple.Item(1);

            auto columnName = TString(nameNode.Value());
            auto columnType = typeNode.Ref().GetTypeAnn();
            YQL_ENSURE(columnType && columnType->GetKind() == ETypeAnnotationKind::Type);

            auto type = columnType->Cast<TTypeExprType>()->GetType();
            auto notNull = type->GetKind() != ETypeAnnotationKind::Optional;
            auto actualType = RemoveAllOptionals(type);

            TKikimrColumnMetadata columnMeta;
            columnMeta.Name = columnName;
            columnMeta.Type = FormatType(actualType);
            columnMeta.NotNull = notNull;

            out.ColumnOrder.push_back(columnName);
            out.Columns.insert(std::make_pair(columnName, columnMeta));
        }
        if (settings.DataSourcePath) {
            out.DataSourcePath = *settings.DataSourcePath;
        }
        if (settings.Location) {
            out.Location = *settings.Location;
        }
        out.SourceTypeParameters = settings.ExternalSourceParameters;
        return out;
    }

    TDropExternalTableSettings ParseDropExternalTableSettings(TKiDropTable drop) {
        return TDropExternalTableSettings{
            .ExternalTable = TString(drop.Table())
        };
    }

    TAlterTableStoreSettings ParseAlterTableStoreSettings(TKiAlterTable alter) {
        return TAlterTableStoreSettings{
            .TableStore = TString(alter.Table())
        };
    }

    TDropTableStoreSettings ParseDropTableStoreSettings(TKiDropTable drop) {
        return TDropTableStoreSettings{
            .TableStore = TString(drop.Table())
        };
    }

    TAnalyzeSettings ParseAnalyzeSettings(const TKiAnalyzeTable& analyze) {
        TVector<TString> columns;
        for (const auto& column: analyze.Columns()) {
            columns.push_back(TString(column.Ptr()->Content()));
        }

        return TAnalyzeSettings{
            .TablePath = TString(analyze.Table()),
            .Columns = std::move(columns),
            .SampleRate = analyze.SampleRate()
                ? FromString<double>(analyze.SampleRate().Cast<TCoDouble>().Literal().Value())
                : 1.0,
        };
    }

    TSequenceSettings ParseSequenceSettings(const TCoNameValueTupleList& sequenceSettings) {
        TSequenceSettings result;
        for (const auto& setting: sequenceSettings) {
            auto name = setting.Name().Value();
            auto value = TString(setting.Value().template Cast<TCoAtom>().Value());
            if (name == "start") {
                result.StartValue = FromString<i64>(value);
            } else if (name == "maxvalue") {
                result.MaxValue = FromString<i64>(value);
            } else if (name == "minvalue") {
                result.MinValue = FromString<i64>(value);
            } else if (name == "cache") {
                result.Cache = FromString<ui64>(value);
            } else if (name == "cycle") {
                result.Cycle = value == "1" ? true : false;
            } else if (name == "increment") {
                result.Increment = FromString<i64>(value);
            } else if (name == "restart") {
                result.Restart = true;
                if (!value.empty()) {
                    result.RestartValue = FromString<i64>(value);
                }
            }
        }
        return result;
    }

    TCreateSequenceSettings ParseCreateSequenceSettings(TKiCreateSequence createSequence) {
        TCreateSequenceSettings createSequenceSettings;
        createSequenceSettings.Name = TString(createSequence.Sequence());
        createSequenceSettings.Temporary = TString(createSequence.Temporary()) == "true" ? true : false;
        createSequenceSettings.SequenceSettings = ParseSequenceSettings(createSequence.SequenceSettings());
        createSequenceSettings.SequenceSettings.DataType = TString(createSequence.ValueType());

        return createSequenceSettings;
    }

    TDropSequenceSettings ParseDropSequenceSettings(TKiDropSequence dropSequence) {
        return TDropSequenceSettings{
            .Name = TString(dropSequence.Sequence())
        };
    }

    TAlterSequenceSettings ParseAlterSequenceSettings(TKiAlterSequence alterSequence) {
        TAlterSequenceSettings alterSequenceSettings;
        alterSequenceSettings.Name = TString(alterSequence.Sequence());
        alterSequenceSettings.SequenceSettings = ParseSequenceSettings(alterSequence.SequenceSettings());
        if (TString(alterSequence.ValueType()) != "Null") {
            alterSequenceSettings.SequenceSettings.DataType = TString(alterSequence.ValueType());
        }

        return alterSequenceSettings;
    }

    TSecretSettings ParseSecretSettings(TKiCreateSecret createSecret) {
        TSecretSettings settings;
        settings.Name = TString(createSecret.Secret());
        if (auto value = TString(createSecret.Value())) {
            settings.Value = std::move(value);
        }
        if (auto paramName = TString(createSecret.ValueParamName())) {
            settings.ValueParamName = std::move(paramName);
        }
        if (auto inheritPermissions = TString(createSecret.InheritPermissions())) {
            settings.InheritPermissions = FromString<bool>(inheritPermissions);
        }
        settings.ReplaceIfExists = (TString(createSecret.ReplaceIfExists()) == "1");
        settings.ExistingOk = (TString(createSecret.ExistingOk()) == "1");
        return settings;
    }

    TSecretSettings ParseSecretSettings(TKiAlterSecret alterSecret) {
        TSecretSettings settings;
        settings.Name = TString(alterSecret.Secret());
        if (auto value = TString(alterSecret.Value())) {
            settings.Value = std::move(value);
        }
        if (auto paramName = TString(alterSecret.ValueParamName())) {
            settings.ValueParamName = std::move(paramName);
        }
        settings.MissingOk = (TString(alterSecret.MissingOk()) == "1");
        return settings;
    }

    TSecretSettings ParseSecretSettings(TKiDropSecret dropSecret) {
        TSecretSettings settings;
        settings.Name = TString(dropSecret.Secret());
        settings.MissingOk = (TString(dropSecret.MissingOk()) == "1");
        return settings;
    }

    bool GetBoolValue(const TCoNameValueTuple& setting) {
        return FromString<bool>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
    }

    auto GetStringValue(const TCoNameValueTuple& setting) {
        return TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
    }

    std::optional<ui64> GetTimestampValue(const TCoNameValueTuple& setting) {
        if(setting.Value().Maybe<TCoDatetime>()) {
            return FromString<ui64>(setting.Value().Cast<TCoDatetime>().Literal().Value());
        } else if (setting.Value().Maybe<TCoTimestamp>()) {
            return FromString<ui64>(setting.Value().Cast<TCoTimestamp>().Literal().Value()) / 1'000'000ull;
        } else {
            try {
                return FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
            } catch (const yexception& e) {
                return std::nullopt;
            }
        }
    }

    auto GetConsumerTimestampParseError(const auto& consumer, auto field) {
        return TStringBuilder() <<  "Failed to parse " << field << " setting value for consumer "
                                << consumer.Name().StringValue()
                                << ". Datetime(), Timestamp or integer value is supported";
    }

    auto GetIntValue(const TCoNameValueTuple& setting) {
        return FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
    }

    auto GetIntervalValue(const TCoNameValueTuple& setting) {
        return TDuration::MicroSeconds(FromString<ui64>(setting.Value().Cast<TCoInterval>().Literal().Value()));
    }

    [[nodiscard]] TString AddConsumerToTopicRequest(
            Ydb::Topic::Consumer* protoConsumer, const TCoTopicConsumer& consumer
    ) {
        std::optional<TString> type;
        std::optional<bool> keepMessagesOrder;
        std::optional<TDuration> defaultProcessingTimeout;
        std::optional<TString> policy;
        std::optional<ui64> maxProcessingAttempts;
        std::optional<TString> dlq;
        std::optional<TDuration> receiveMessageWaitTime;
        std::optional<TDuration> receiveMessageDelay;


        protoConsumer->set_name(consumer.Name().StringValue());
        auto settings = consumer.Settings().Cast<TCoNameValueTupleList>();
        for (const auto& setting : settings) {
            auto name = setting.Name().Value();

            if (name == "important") {
                protoConsumer->set_important(GetBoolValue(setting));
            } else if (name == "replicate_offsets") {
                protoConsumer->set_replicate_offsets(GetBoolValue(setting));
            } else if (name == "setAvailabilityPeriod"sv) {
                auto period = GetIntervalValue(setting);
                protoConsumer->mutable_availability_period()->set_seconds(period.Seconds());
                protoConsumer->mutable_availability_period()->set_nanos(period.NanoSecondsOfSecond());
            } else if (name == "setReadFromTs"sv) {
                auto tsValue = GetTimestampValue(setting);
                if (!tsValue) {
                    return GetConsumerTimestampParseError(consumer, "read_from");
                }
                protoConsumer->mutable_read_from()->set_seconds(tsValue.value());
            } else if (name == "setSupportedCodecs"sv) {
                auto codecs = GetTopicCodecsFromString(
                        TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );

                auto* protoCodecs = protoConsumer->mutable_supported_codecs();
                for (auto codec : codecs) {
                    protoCodecs->add_codecs(codec);
                }
            } else if (name == "type"sv) {
                type = to_lower(GetStringValue(setting));
                if (type.value() == "streaming") {
                    protoConsumer->mutable_streaming_consumer_type();
                } else if (type.value() == "shared") {
                    protoConsumer->mutable_shared_consumer_type();
                } else {
                    return TStringBuilder() << "Unknown consumer type: " << type.value();
                }
            } else if (name == "keep_messages_order"sv) {
                keepMessagesOrder = GetBoolValue(setting);
                protoConsumer->mutable_shared_consumer_type()->set_keep_messages_order(keepMessagesOrder.value());
            } else if (name == "default_processing_timeout"sv) {
                defaultProcessingTimeout = GetIntervalValue(setting);
                auto* value = protoConsumer->mutable_shared_consumer_type()->mutable_default_processing_timeout();
                value->set_seconds(defaultProcessingTimeout->Seconds());
                value->set_nanos(defaultProcessingTimeout->NanoSecondsOfSecond());
            } else if (name == "max_processing_attempts"sv) {
                maxProcessingAttempts = GetIntValue(setting);
                protoConsumer->mutable_shared_consumer_type()->mutable_dead_letter_policy()->mutable_condition()->set_max_processing_attempts(maxProcessingAttempts.value());
            } else if (name == "dead_letter_policy"sv) {
                policy = to_lower(GetStringValue(setting));
                auto policyProto = protoConsumer->mutable_shared_consumer_type()->mutable_dead_letter_policy();
                if (policy.value() == "move"sv) {
                    policyProto->set_enabled(true);
                    policyProto->mutable_move_action();
                } else if (policy.value() == "delete"sv) {
                    policyProto->set_enabled(true);
                    policyProto->mutable_delete_action();
                } else if (policy.value() == "none"sv) {
                    policyProto->set_enabled(false);
                } else {
                    return TStringBuilder() << "Unknown dead letter policy: " << policy.value();
                }
            } else if (name == "dead_letter_queue"sv) {
                dlq = GetStringValue(setting);
                auto policyProto = protoConsumer->mutable_shared_consumer_type()->mutable_dead_letter_policy();
                policyProto->mutable_move_action()->set_dead_letter_queue(dlq.value());
            } else if (name == "receive_message_wait_time"sv) {
                receiveMessageWaitTime = GetIntervalValue(setting);
                auto* value = protoConsumer->mutable_shared_consumer_type()->mutable_receive_message_wait_time();
                value->set_seconds(receiveMessageWaitTime->Seconds());
                value->set_nanos(receiveMessageWaitTime->NanoSecondsOfSecond());
            } else if (name == "receive_message_delay"sv) {
                receiveMessageDelay = GetIntervalValue(setting);
                auto* value = protoConsumer->mutable_shared_consumer_type()->mutable_receive_message_delay();
                value->set_seconds(receiveMessageDelay->Seconds());
                value->set_nanos(receiveMessageDelay->NanoSecondsOfSecond());
            }
        }

        if (!type || type.value() == "streaming"sv) {
            if (keepMessagesOrder) {
                return TStringBuilder() << "keep_messages_order is not supported for streaming consumers";
            }
            if (defaultProcessingTimeout) {
                return TStringBuilder() << "default_processing_timeout is not supported for streaming consumers";
            }
            if (maxProcessingAttempts) {
                return TStringBuilder() << "max_processing_attempts is not supported for streaming consumers";
            }
            if (policy) {
                return TStringBuilder() << "dead_letter_policy is not supported for streaming consumers";
            }
            if (dlq) {
                return TStringBuilder() << "dead_letter_queue is not supported for streaming consumers";
            }
            if (receiveMessageWaitTime) {
                return TStringBuilder() << "receive_message_wait_time is not supported for streaming consumers";
            }
            if (receiveMessageDelay) {
                return TStringBuilder() << "receive_message_delay is not supported for streaming consumers";
            }
        } else {
            if (!policy || policy.value() == "none"sv) {
                if (maxProcessingAttempts) {
                    return TStringBuilder() << "max_processing_attempts is not supported for shared consumers with dead letter policy 'none'";
                }
                if (dlq) {
                    return TStringBuilder() << "dead_letter_queue is not supported for shared consumers with dead letter policy 'none'";
                }
            } else if (policy.value() == "delete"sv) {
                if (dlq) {
                    return TStringBuilder() << "dead_letter_queue is not supported for shared consumers with dead letter policy 'delete'";
                }
            } else {
                if (!dlq) {
                    return TStringBuilder() << "dead_letter_queue is required for shared consumers with dead letter policy 'move'";
                }
            }
        }

        return {};
    }

    [[nodiscard]] TString AddAlterConsumerToTopicRequest(
            Ydb::Topic::AlterConsumer* protoConsumer, const TCoTopicConsumer& consumer
    ) {
        protoConsumer->set_name(consumer.Name().StringValue());
        auto settings = consumer.Settings().Cast<TCoNameValueTupleList>();

        std::optional<TString> alterPolicy;
        std::optional<TString> alterDLQ;

        for (const auto& setting : settings) {
            //ToDo[RESET]: Add reset when supported
            auto name = setting.Name().Value();
            if (name == "important") {
                protoConsumer->set_set_important(GetBoolValue(setting));
            } else if (name == "replicate_offsets") {
                protoConsumer->set_set_replicate_offsets(GetBoolValue(setting));
            } else if (name == "setAvailabilityPeriod"sv) {
                auto period = GetIntervalValue(setting);
                protoConsumer->mutable_set_availability_period()->set_seconds(period.Seconds());
                protoConsumer->mutable_set_availability_period()->set_nanos(period.NanoSecondsOfSecond());
            } else if (name == "resetAvailabilityPeriod"sv) {
                protoConsumer->mutable_reset_availability_period();
            } else if (name == "setReadFromTs") {
                auto tsValue = GetTimestampValue(setting);
                if (!tsValue) {
                    return GetConsumerTimestampParseError(consumer, "read_from");
                }
                protoConsumer->mutable_set_read_from()->set_seconds(tsValue.value());
            } else if (name == "setSupportedCodecs") {
                auto codecs = GetTopicCodecsFromString(
                        TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
                auto* protoCodecs = protoConsumer->mutable_set_supported_codecs();
                for (auto codec : codecs) {
                    protoCodecs->add_codecs(codec);
                }
            } else if (name == "default_processing_timeout"sv) {
                auto period = GetIntervalValue(setting);
                auto* value = protoConsumer->mutable_alter_shared_consumer_type()->mutable_set_default_processing_timeout();
                value->set_seconds(period.Seconds());
                value->set_nanos(period.NanoSecondsOfSecond());
            } else if (name == "max_processing_attempts"sv) {
                protoConsumer->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()->mutable_alter_condition()->set_set_max_processing_attempts(GetIntValue(setting));
            } else if (name == "dead_letter_policy"sv) {
                alterPolicy = GetStringValue(setting);
                auto policyProto = protoConsumer->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy();
                if (alterPolicy.value() == "move"sv) {
                    policyProto->set_set_enabled(true);
                    policyProto->mutable_set_move_action();
                } else if (alterPolicy.value() == "delete"sv) {
                    policyProto->set_set_enabled(true);
                    policyProto->mutable_set_delete_action();
                } else if (alterPolicy.value() == "none"sv) {
                    policyProto->set_set_enabled(false);
                } else {
                    return TStringBuilder() << "Unknown dead letter policy: " << alterPolicy.value();
                }
            } else if (name == "dead_letter_queue"sv) {
                alterDLQ = GetStringValue(setting);
            } else if (name == "receive_message_wait_time"sv) {
                auto period = GetIntervalValue(setting);
                auto* value = protoConsumer->mutable_alter_shared_consumer_type()->mutable_set_receive_message_wait_time();
                value->set_seconds(period.Seconds());
                value->set_nanos(period.NanoSecondsOfSecond());
            } else if (name == "receive_message_delay"sv) {
                auto period = GetIntervalValue(setting);
                auto* value = protoConsumer->mutable_alter_shared_consumer_type()->mutable_set_receive_message_delay();
                value->set_seconds(period.Seconds());
                value->set_nanos(period.NanoSecondsOfSecond());
            }
        }

        if (alterDLQ) {
            auto policyProto = protoConsumer->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy();
            if (alterPolicy) {
                if (alterPolicy.value() == "move"sv) {
                    policyProto->mutable_set_move_action()->set_dead_letter_queue(alterDLQ.value());
                } else {
                    return TStringBuilder() << "The dead_letter_queue option can only be used with dead_letter_policy 'move'";
                }
            } else {
                policyProto->mutable_alter_move_action()->set_set_dead_letter_queue(alterDLQ.value());
            }
        }

        return {};
    }

    void AddTopicSettingsToRequest(Ydb::Topic::CreateTopicRequest* request, const TCoNameValueTupleList& topicSettings) {
        for (const auto& setting : topicSettings) {
            auto name = setting.Name().Value();
            if (name == "setMinPartitions") {
                ui32 value = 0;
                const auto literal = setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
                if (!TryFromString<ui32>(literal, value)) {
                    ythrow yexception() << "min_active_partitions value is out of Uint32 range: " << literal;
                }
                request->mutable_partitioning_settings()->set_min_active_partitions(value);
            } else if (name == "setMaxPartitions") {
                ui32 value = 0;
                const auto literal = setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
                if (!TryFromString<ui32>(literal, value)) {
                    ythrow yexception() << "max_active_partitions value is out of Uint32 range: " << literal;
                }
                request->mutable_partitioning_settings()->set_max_active_partitions(value);
            } else if (name == "setRetentionPeriod") {
                auto microValue = FromString<ui64>(setting.Value().Cast<TCoInterval>().Literal().Value());
                request->mutable_retention_period()->set_seconds(
                        static_cast<ui64>(microValue / 1'000'000)
                );
            } else if (name == "setRetentionStorage") {
                request->set_retention_storage_mb(
                        FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
            } else if (name == "setPartitionWriteSpeed") {
                request->set_partition_write_speed_bytes_per_second(
                        FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
            } else if (name == "setPartitionWriteBurstSpeed") {
                request->set_partition_write_burst_bytes(
                        FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
            }  else if (name == "setMeteringMode") {
                Ydb::Topic::MeteringMode meteringMode;
                auto result = GetTopicMeteringModeFromString(
                        TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()),
                        meteringMode
                );
                YQL_ENSURE(result);
                request->set_metering_mode(meteringMode);
            } else if (name == "setSupportedCodecs") {
                auto codecs = GetTopicCodecsFromString(
                        TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
                auto* protoCodecs = request->mutable_supported_codecs();
                for (auto codec : codecs) {
                        protoCodecs->add_codecs(codec);
                }
            } else if (name == "setAutoPartitioningStabilizationWindow") {
                auto microValue = FromString<ui64>(setting.Value().Cast<TCoInterval>().Literal().Value());
                request->mutable_partitioning_settings()->mutable_auto_partitioning_settings()->mutable_partition_write_speed()->mutable_stabilization_window()->set_seconds(
                        static_cast<ui64>(microValue / 1'000'000)
                );
            } else if (name == "setAutoPartitioningUpUtilizationPercent") {
                request->mutable_partitioning_settings()->mutable_auto_partitioning_settings()->mutable_partition_write_speed()->set_up_utilization_percent(
                        FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
            } else if (name == "setAutoPartitioningDownUtilizationPercent") {
                request->mutable_partitioning_settings()->mutable_auto_partitioning_settings()->mutable_partition_write_speed()->set_down_utilization_percent(
                        FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
            } else if (name == "setAutoPartitioningStrategy") {
                Ydb::Topic::AutoPartitioningStrategy strategy;
                auto result = GetTopicAutoPartitioningStrategyFromString(
                        TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()),
                        strategy
                );
                YQL_ENSURE(result);
                request->mutable_partitioning_settings()->mutable_auto_partitioning_settings()->set_strategy(strategy);
            } else if (name == "setMetricsLevel") {
                auto metricsLevel = FromString<i32>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                request->set_metrics_level(metricsLevel);
            } else if (name == "setContentBasedDeduplication") {
                auto value = FromString<bool>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                request->set_content_based_deduplication(value);
            }
        }
    }

    void AddAlterTopicSettingsToRequest(Ydb::Topic::AlterTopicRequest* request, const TCoNameValueTupleList& topicSettings) {
        for (const auto& setting : topicSettings) {
            auto name = setting.Name().Value();
            if (name == "setMinPartitions") {
                ui32 value = 0;
                const auto literal = setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
                if (!TryFromString<ui32>(literal, value)) {
                    ythrow yexception() << "min_active_partitions value is out of Uint32 range: " << literal;
                }
                request->mutable_alter_partitioning_settings()->set_set_min_active_partitions(value);
            } else if (name == "setMaxPartitions") {
                ui32 value = 0;
                const auto literal = setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
                if (!TryFromString<ui32>(literal, value)) {
                    ythrow yexception() << "max_active_partitions value is out of Uint32 range: " << literal;
                }
                request->mutable_alter_partitioning_settings()->set_set_max_active_partitions(value);
            } else if (name == "setRetentionPeriod") {
                auto microValue = FromString<ui64>(setting.Value().Cast<TCoInterval>().Literal().Value());
                request->mutable_set_retention_period()->set_seconds(
                        static_cast<ui64>(microValue / 1'000'000)
                );
            } else if (name == "setRetentionStorage") {
                request->set_set_retention_storage_mb(
                        FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
            } else if (name == "setPartitionWriteSpeed") {
                request->set_set_partition_write_speed_bytes_per_second(
                        FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
            } else if (name == "setPartitionWriteBurstSpeed") {
                request->set_set_partition_write_burst_bytes(
                        FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
            }  else if (name == "setMeteringMode") {
                Ydb::Topic::MeteringMode meteringMode;
                auto result = GetTopicMeteringModeFromString(
                        TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()),
                        meteringMode
                );
                YQL_ENSURE(result);
                request->set_set_metering_mode(meteringMode);
            } else if (name == "setSupportedCodecs") {
                auto codecs = GetTopicCodecsFromString(
                        TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
                auto* protoCodecs = request->mutable_set_supported_codecs();
                for (auto codec : codecs) {
                    protoCodecs->add_codecs(codec);
                }
            } else if (name == "setAutoPartitioningStabilizationWindow") {
                auto microValue = FromString<ui64>(setting.Value().Cast<TCoInterval>().Literal().Value());
                request->mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()->mutable_set_partition_write_speed()->mutable_set_stabilization_window()->set_seconds(
                        static_cast<ui64>(microValue / 1'000'000)
                );
            } else if (name == "setAutoPartitioningUpUtilizationPercent") {
                request->mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()->mutable_set_partition_write_speed()->set_set_up_utilization_percent(
                        FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
            } else if (name == "setAutoPartitioningDownUtilizationPercent") {
                request->mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()->mutable_set_partition_write_speed()->set_set_down_utilization_percent(
                        FromString<ui64>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value())
                );
            } else if (name == "setAutoPartitioningStrategy") {
                Ydb::Topic::AutoPartitioningStrategy strategy;
                auto result = GetTopicAutoPartitioningStrategyFromString(
                        TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()),
                        strategy
                );
                YQL_ENSURE(result);
                request->mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()->set_set_strategy(strategy);
            } else if (name == "setMetricsLevel") {
                auto metricsLevel = FromString<i32>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                request->set_set_metrics_level(metricsLevel);
            } else if (name == "resetMetricsLevel") {
                request->mutable_reset_metrics_level();
            } else if (name == "resetRetentionPeriod") {
                request->mutable_set_retention_period()->set_seconds(TDuration::Days(1).Seconds());
            } else if (name == "resetRetentionStorage") {
                request->set_set_retention_storage_mb(0);
            } else if (name == "resetPartitionWriteSpeed") {
                request->set_set_partition_write_speed_bytes_per_second(0);
            } else if (name == "resetPartitionWriteBurstSpeed") {
                request->set_set_partition_write_burst_bytes(0);
            } else if (name == "resetSupportedCodecs") {
                request->mutable_set_supported_codecs();
            } else if (name == "resetAutoPartitioningStabilizationWindow") {
                request->mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()
                    ->mutable_set_partition_write_speed()->mutable_set_stabilization_window()->set_seconds(300);
            } else if (name == "resetAutoPartitioningUpUtilizationPercent") {
                request->mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()
                    ->mutable_set_partition_write_speed()->set_set_up_utilization_percent(90);
            } else if (name == "resetAutoPartitioningDownUtilizationPercent") {
                request->mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()
                    ->mutable_set_partition_write_speed()->set_set_down_utilization_percent(30);
            } else if (name == "setContentBasedDeduplication") {
                auto value = FromString<bool>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                request->set_set_content_based_deduplication(value);
            } else if (name == "resetContentBasedDeduplication") {
                request->set_set_content_based_deduplication(false);
            }
        }
    }

    bool IsPartitioningSetting(TStringBuf name) {
        return name == "autoPartitioningBySize"
            || name == "partitionSizeMb"
            || name == "autoPartitioningByLoad"
            || name == "minPartitions"
            || name == "maxPartitions";
    }

    [[nodiscard]] bool ParsePartitioningSettings(
        Ydb::Table::PartitioningSettings& partitioningSettings,
        const TCoNameValueTuple& setting,
        TExprContext& ctx
    ) {
        auto name = setting.Name().Value();
        if (name == "autoPartitioningBySize") {
            auto val = to_lower(setting.Value().Cast<TCoAtom>().StringValue());
            if (val == "enabled") {
                partitioningSettings.set_partitioning_by_size(Ydb::FeatureFlag::ENABLED);
            } else if (val == "disabled") {
                partitioningSettings.set_partitioning_by_size(Ydb::FeatureFlag::DISABLED);
            } else {
                ctx.AddError(
                    TIssue(ctx.GetPosition(setting.Value().Cast<TCoAtom>().Pos()),
                           TStringBuilder() << "Unknown feature flag '" << val << "' for auto partitioning by size"
                    )
                );
                return false;
            }
        } else if (name == "partitionSizeMb") {
            ui64 value = FromString<ui64>(
                setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
            );
            if (value) {
                partitioningSettings.set_partition_size_mb(value);
            } else {
                ctx.AddError(
                    TIssue(ctx.GetPosition(setting.Name().Pos()),
                           "Can't set preferred partition size to 0. "
                           "To disable auto partitioning by size use 'SET AUTO_PARTITIONING_BY_SIZE DISABLED'"
                    )
                );
                return false;
            }
        } else if (name == "autoPartitioningByLoad") {
            auto val = to_lower(setting.Value().Cast<TCoAtom>().StringValue());
            if (val == "enabled") {
                partitioningSettings.set_partitioning_by_load(Ydb::FeatureFlag::ENABLED);
            } else if (val == "disabled") {
                partitioningSettings.set_partitioning_by_load(Ydb::FeatureFlag::DISABLED);
            } else {
                ctx.AddError(
                    TIssue(ctx.GetPosition(setting.Value().Cast<TCoAtom>().Pos()),
                           TStringBuilder() << "Unknown feature flag '" << val << "' for auto partitioning by load"
                    )
                );
                return false;
            }
        } else if (name == "minPartitions") {
            ui64 value = FromString<ui64>(
                setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
            );
            if (value) {
                partitioningSettings.set_min_partitions_count(value);
            } else {
                ctx.AddError(
                    TIssue(ctx.GetPosition(setting.Name().Pos()),
                           "Can't set min partition count to 0"
                    )
                );
                return false;
            }
        } else if (name == "maxPartitions") {
            ui64 value = FromString<ui64>(
                setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
            );
            if (value) {
                partitioningSettings.set_max_partitions_count(value);
            } else {
                ctx.AddError(
                    TIssue(ctx.GetPosition(setting.Name().Pos()),
                           "Can't set max partition count to 0"
                    )
                );
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] bool ParseReadReplicasSettings(
        Ydb::Table::ReadReplicasSettings& readReplicasSettings,
        const TCoNameValueTuple& setting,
        TExprContext& ctx
    ) {
        const auto replicasSettings = TString(
            setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
        );

        Ydb::StatusIds::StatusCode code;
        TString errText;
        if (!ConvertReadReplicasSettingsToProto(replicasSettings, readReplicasSettings, code, errText)) {

            ctx.AddError(YqlIssue(ctx.GetPosition(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Pos()),
                                  NYql::YqlStatusFromYdbStatus(code),
                                  errText));
            return false;
        }

        return true;
    }

    bool IsIamSetting(TStringBuf name) {
        return name == "service_account_id"
            || name == "initial_token"
            || name == "initial_token_secret_name"
            || name == "initial_token_secret_path"
            || name == "resource_id";
    }

    // The gateway omits empty strings. Reject explicit empty replacements
    // while we can still distinguish them from omitted IAM settings.
    bool ValidateAlterIamSettings(const TCoNameValueTupleList& settings, TExprContext& ctx) {
        for (auto setting : settings) {
            const auto name = setting.Name().Value();
            if (IsIamSetting(name) && setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value().empty()) {
                ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                    TStringBuilder() << to_upper(TString(name)) << " must not be empty"));
                return false;
            }
        }
        return true;
    }

    bool ParseAsyncReplicationSettingsBase(
        TReplicationSettingsBase& dstSettings, const TCoNameValueTupleList& srcSettings, TExprContext& ctx, TPositionHandle pos,
        bool disableOldSecretCreation, const TString& objectName = "replication"
    ) {
        for (auto setting : srcSettings) {
            auto name = setting.Name().Value();
            if (name == "connection_string") {
                dstSettings.ConnectionString = setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "endpoint") {
                dstSettings.Endpoint = setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "database") {
                dstSettings.Database = setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "token") {
                dstSettings.EnsureOAuthToken().Token =
                    setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "token_secret_name" || name == "token_secret_path") {
                dstSettings.EnsureOAuthToken().TokenSecretName =
                    setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "user") {
                dstSettings.EnsureStaticCredentials().UserName =
                    setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "password") {
                dstSettings.EnsureStaticCredentials().Password =
                    setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "password_secret_name" || name == "password_secret_path") {
                dstSettings.EnsureStaticCredentials().PasswordSecretName =
                    setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "service_account_id") {
                dstSettings.EnsureIamCredentials().ServiceAccountId =
                    setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "initial_token") {
                dstSettings.EnsureIamCredentials().InitialToken.Token =
                    setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "initial_token_secret_name" || name == "initial_token_secret_path") {
                dstSettings.EnsureIamCredentials().InitialToken.TokenSecretName =
                    setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "resource_id") {
                dstSettings.EnsureIamCredentials().ResourceId =
                    setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "ca_cert") {
                dstSettings.CaCert = setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value();
            } else if (name == "state") {
                auto value = ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                if (to_lower(value) == "done") {
                    dstSettings.EnsureStateDone();
                } else if (to_lower(value) == "paused") {
                    dstSettings.StatePaused = true;
                } else if (to_lower(value) == "standby" || to_lower(value) == "active") {
                    dstSettings.StateStandBy = true;
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << "Unknown " << objectName << " state: " << value));
                    return false;
                }
            } else if (name == "failover_mode") {
                auto value = ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                if (to_lower(value) == "consistent") {
                    dstSettings.EnsureStateDone(TReplicationSettings::EFailoverMode::Consistent);
                } else if (to_lower(value) == "force") {
                    dstSettings.EnsureStateDone(TReplicationSettings::EFailoverMode::Force);
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << "Unknown failover mode: " << value));
                    return false;
                }
            }
        }

        if (dstSettings.ConnectionString && (dstSettings.Endpoint || dstSettings.Database)) {
            ctx.AddError(TIssue(ctx.GetPosition(pos),
                "CONNECTION_STRING and ENDPOINT/DATABASE are mutually exclusive"));
            return false;
        }

        const auto authCredentials = int(!!dstSettings.OAuthToken)
            + int(!!dstSettings.StaticCredentials)
            + int(!!dstSettings.IamCredentials);
        if (authCredentials > 1) {
            ctx.AddError(TIssue(ctx.GetPosition(pos),
                "TOKEN, USER/PASSWORD and SERVICE_ACCOUNT_ID/INITIAL_TOKEN are mutually exclusive"));
            return false;
        }

        if (const auto& x = dstSettings.OAuthToken; x && x->Token && x->TokenSecretName) {
            ctx.AddError(TIssue(ctx.GetPosition(pos),
                "TOKEN and TOKEN_SECRET_NAME are mutually exclusive"));
            return false;
        }

        if (const auto& x = dstSettings.StaticCredentials; x && x->Password && x->PasswordSecretName) {
            ctx.AddError(TIssue(ctx.GetPosition(pos),
                "PASSWORD and PASSWORD_SECRET_NAME are mutually exclusive"));
            return false;
        }

        if (const auto& x = dstSettings.IamCredentials; x && x->InitialToken.Token && x->InitialToken.TokenSecretName) {
            ctx.AddError(TIssue(ctx.GetPosition(pos),
                "INITIAL_TOKEN and INITIAL_TOKEN_SECRET_NAME are mutually exclusive"));
            return false;
        }

        if (disableOldSecretCreation) {
            auto checkSecret = [&](const TString& secretName) {
                if (secretName && !secretName.StartsWith('/')) {
                    ctx.AddError(
                        TIssue(
                            ctx.GetPosition(pos),
                            "Old secrets are disabled for creating new objects. Please use new secrets"
                        )
                    );
                    return false;
                }
                return true;
            };

            if (const auto& x = dstSettings.OAuthToken; x && !checkSecret(x->TokenSecretName)) {
                return false;
            }
            if (const auto& x = dstSettings.StaticCredentials; x && !checkSecret(x->PasswordSecretName)) {
                return false;
            }
            if (const auto& x = dstSettings.IamCredentials; x && !checkSecret(x->InitialToken.TokenSecretName)) {
                return false;
            }
        }

        return true;
    }

    bool ParseAsyncReplicationSettings(
        TReplicationSettings& dstSettings, const TCoNameValueTupleList& srcSettings, TExprContext& ctx, TPositionHandle pos,
        bool disableOldSecretCreation
    ) {

        if (!ParseAsyncReplicationSettingsBase(dstSettings, srcSettings, ctx, pos, disableOldSecretCreation)) {
            return false;
        }

        for (auto setting : srcSettings) {
            auto name = setting.Name().Value();
            if (name == "consistency_level") {
                auto value = ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                if (to_lower(value) == "global") {
                    dstSettings.EnsureGlobalConsistency();
                } else if (to_lower(value) == "row") {
                    dstSettings.EnsureRowConsistency();
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << "Unknown consistency level: " << value));
                    return false;
                }
            } else if (name == "commit_interval") {
                YQL_ENSURE(setting.Value().Maybe<TCoInterval>());
                const auto value = FromString<i64>(
                    setting.Value().Cast<TCoInterval>().Literal().Value()
                );

                if (value < static_cast<i64>(TDuration::Seconds(1).MicroSeconds())) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << name << " must be at least 1 second"));
                    return false;
                }

                dstSettings.EnsureGlobalConsistency().CommitInterval = TDuration::FromValue(value);
            } else if (name == "availability_period") {
                dstSettings.AvailabilityPeriod = NKikimrReplication::TAvailabilityPeriod();
                auto& period = *dstSettings.AvailabilityPeriod;
                if (const auto interval = setting.Value().Maybe<TCoInterval>()) {
                    const auto value = FromString<i64>(interval.Cast().Literal().Value());
                    if (value <= 0) {
                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()), "Availability period must be positive"));
                        return false;
                    }
                    NKikimr::SetDuration(TDuration::FromValue(value), *period.MutableDuration());
                } else if (const auto value = setting.Value().Maybe<TCoString>();
                    value && to_lower(TString(value.Cast().Literal().Value())) == "unlimited")
                {
                    period.MutableUnlimited();
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()), "Invalid availability period"));
                    return false;
                }
            } else if (name == "initial_scan") {
                YQL_ENSURE(setting.Value().Maybe<TCoBool>());
                dstSettings.InitialScan = FromString<bool>(setting.Value().Cast<TCoBool>().Literal().Value());
            } else if (name == "consumer") {
                if (!setting.Value().Maybe<TCoString>() && !setting.Value().Maybe<TCoUtf8>()) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()), "CONSUMER must be a string literal"));
                    return false;
                }
                dstSettings.ConsumerName = setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().StringValue();
                if (dstSettings.ConsumerName->empty()) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()), "CONSUMER must not be empty"));
                    return false;
                }
            } else if (name == "bootstrap") {
                auto value = ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                const auto mode = to_lower(value);
                if (mode != "scan" && mode != "import" && mode != "switchover") {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << "Unknown bootstrap mode: " << value));
                    return false;
                }
                dstSettings.Bootstrap = mode;
            }
        }

        if (dstSettings.RowConsistency && dstSettings.GlobalConsistency) {
            ctx.AddError(TIssue(ctx.GetPosition(pos), "Ambiguous consistency level"));
            return false;
        }

        return true;
    }

    bool ParseTransferSettings(
        TTransferSettings& dstSettings, const TCoNameValueTupleList& srcSettings, TExprContext& ctx, TPositionHandle pos,
        bool disableOldSecretCreation
    ) {
        if (!ParseAsyncReplicationSettingsBase(dstSettings, srcSettings, ctx, pos, disableOldSecretCreation, "transfer")) {
            return false;
        }

        for (auto setting : srcSettings) {
            auto name = setting.Name().Value();
            if (name == "batch_size_bytes") {
                auto value = ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                auto batchSizeBytes = FromString<i64>(value);
                if (batchSizeBytes <= 0) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << name << " must be greater than 0 but " << value));
                    return false;
                }
                dstSettings.EnsureBatching().BatchSizeBytes = batchSizeBytes;
            } else if (name == "flush_interval") {
                if (!setting.Value().Maybe<TCoInterval>()) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << name << " must be Interval"));
                    return false;
                }

                const auto value = FromString<i64>(
                    setting.Value().Cast<TCoInterval>().Literal().Value()
                );

                if (value <= 0) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << name << " must be positive"));
                    return false;
                }

                dstSettings.EnsureBatching().FlushInterval = TDuration::FromValue(value);
            } else if (name == "consumer") {
                auto value = ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                if (value.empty()) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << name << " must be not empty"));
                    return false;
                }

                dstSettings.ConsumerName = value;
            } else if (name == "directory") {
                auto value = ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                if (value.empty()) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << name << " must be not empty"));
                    return false;
                }
                dstSettings.DirectoryPath = value;
            } else if (name == "metrics_level") {
                auto value = to_lower(ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()));
                if (value.empty()) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << name << " must be not empty"));
                    return false;
                }
                auto& levelSetting = dstSettings.MetricsSettings.ConstructInPlace().Level;
                ui64 numericVal = 0;
                const ui64 maxValue = static_cast<ui64>(TReplicationSettingsBase::TMetricsSettings::EMetricsLevel::Detailed);
                if (TryFromString<ui64>(value, numericVal) && numericVal <= maxValue) {
                    levelSetting = static_cast<TReplicationSettingsBase::TMetricsSettings::EMetricsLevel>(numericVal);
                } else if (value == "database") {
                    levelSetting = TReplicationSettingsBase::TMetricsSettings::EMetricsLevel::Database;
                } else if (value == "object") {
                    levelSetting = TReplicationSettingsBase::TMetricsSettings::EMetricsLevel::Object;
                } else if (value == "detailed") {
                    levelSetting = TReplicationSettingsBase::TMetricsSettings::EMetricsLevel::Detailed;
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << name << " value is invalid: " << value << "."
                            << "Expected numeric value from 0 to " << maxValue << " or one of " << GetEnumAllNames<TReplicationSettingsBase::TMetricsSettings::EMetricsLevel>()
                    ));
                    return false;
                }
            }
        }

        return true;
    }

    bool ParseBackupCollectionSettings(
        TBackupCollectionSettings& dstSettings,
        const TCoNameValueTupleList& srcSettings,
        TExprContext& ctx,
        TPositionHandle pos)
    {
        for (auto setting : srcSettings) {
            auto name = setting.Name().Value();
            if (name == "incremental_backup_enabled") {
                auto value = ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                if (!TryFromString(value, dstSettings.IncrementalBackupEnabled)) {
                    ctx.AddError(TIssue(ctx.GetPosition(pos),
                        "INCREMENTAL_BACKUP_ENABLED must be true or false"));
                    return false;
                }
            } else if (name == "omit_indexes") {
                auto value = ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                if (!TryFromString(value, dstSettings.OmitIndexes)) {
                    ctx.AddError(TIssue(ctx.GetPosition(pos),
                        "OMIT_INDEXES must be true or false"));
                    return false;
                }
            } else if (name == "storage") {
                auto value = ToString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                if (to_lower(value) != "cluster") {
                    ctx.AddError(TIssue(ctx.GetPosition(pos),
                        "Only cluster STORAGE are currently supported"));
                    return false;
                }
            }
        }

        return true;
    }
} // anonymous namespace

class TKiSourceCallableExecutionTransformer : public TAsyncCallbackTransformer<TKiSourceCallableExecutionTransformer> {
private:
    IGraphTransformer::TStatus PeepHole(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) const {
        TPeepholeSettings peepholeSettings;
        bool hasNonDeterministicFunctions;
        auto status = PeepHoleOptimizeNode(input, output, ctx, TypesCtx, nullptr, hasNonDeterministicFunctions, peepholeSettings);
        if (status.Level != TStatus::Ok) {
            ctx.AddError(TIssue(ctx.GetPosition(output->Pos()), TString("Peephole optimization failed for Dq stage")));
            return status;
        }
        return status;
    }

    IGraphTransformer::TStatus GetLambdaBody(TExprNode::TPtr resInput, NKikimrMiniKQL::TType& resultType, TExprContext& ctx, TString& lambda) {
        auto pos = resInput->Pos();
        auto typeAnn = resInput->GetTypeAnn();

        const auto kind = resInput->GetTypeAnn()->GetKind();
        const bool data = kind != ETypeAnnotationKind::Flow && kind != ETypeAnnotationKind::Stream;
        auto node = ctx.WrapByCallableIf(kind != ETypeAnnotationKind::Stream, "ToStream",
                        ctx.WrapByCallableIf(data, "Just", std::move(resInput)));

        auto peepHoleStatus = PeepHole(node, node, ctx);
        if (peepHoleStatus.Level != IGraphTransformer::TStatus::Ok) {
            return peepHoleStatus;
        }

        if (const auto parameter = FindNode(node, [](const TExprNode::TPtr& node) {
            return node->IsCallable("Parameter");
        })) {
            ctx.AddError(TIssue(ctx.GetPosition(parameter->Pos()), TStringBuilder()
                << "Cannot evaluate expression that depends on query parameter: " << parameter->Head().Content()));
            return IGraphTransformer::TStatus::Error;
        }

        auto guard = Guard(*SessionCtx->Query().QueryData->GetAllocState()->Alloc);

        auto input = Build<TDqPhyStage>(ctx, pos)
            .Inputs()
                .Build()
            .Program<TCoLambda>()
                .Args({})
                .Body(node)
            .Build()
            .Settings().Build()
        .Done().Ptr();

        NCommon::TMkqlCommonCallableCompiler compiler;

        auto programLambda = TDqPhyStage(input).Program();

        TVector<TExprBase> fakeReads;
        auto paramsType = NDq::CollectParameters(programLambda, ctx);
        NDq::TSpillingSettings spillingSettings{SessionCtx->Config().GetEnabledSpillingNodes()};
        lambda = NDq::BuildProgram(
            programLambda, *paramsType, compiler, SessionCtx->Query().QueryData->GetAllocState()->TypeEnv,
                *SessionCtx->Query().QueryData->GetAllocState()->HolderFactory.GetFunctionRegistry(),
                ctx, fakeReads, spillingSettings);

        NKikimr::NMiniKQL::TProgramBuilder programBuilder(SessionCtx->Query().QueryData->GetAllocState()->TypeEnv,
            *SessionCtx->Query().QueryData->GetAllocState()->HolderFactory.GetFunctionRegistry());

        TStringStream errorStream;
        auto type = NYql::NCommon::BuildType(*typeAnn, programBuilder, errorStream);
        ExportTypeToProto(type, resultType);

        return IGraphTransformer::TStatus::Ok;
    }

    TString EncodeResultToYson(const NKikimrMiniKQL::TResult& result, bool& truncated) {
        TStringStream ysonStream;
        NYson::TYsonWriter writer(&ysonStream, NYson::EYsonFormat::Binary);
        NYql::IDataProvider::TFillSettings fillSettings;
        fillSettings.AllResultsBytesLimit = Nothing();
        fillSettings.RowsLimitPerWrite = Nothing();
        KikimrResultToYson(ysonStream, writer, result, {}, fillSettings, truncated);

        TStringStream out;
        NYson::TYsonWriter writer2((IOutputStream*)&out);
        writer2.OnBeginMap();
        writer2.OnKeyedItem("Data");
        writer2.OnRaw(ysonStream.Str());
        writer2.OnEndMap();

        return out.Str();
    }

public:
    TKiSourceCallableExecutionTransformer(TIntrusivePtr<IKikimrGateway> gateway,
        TIntrusivePtr<TKikimrSessionContext> sessionCtx,
        TTypeAnnotationContext& types)
        : Gateway(gateway)
        , SessionCtx(sessionCtx)
        , TypesCtx(types) {}

    std::pair<TStatus, TAsyncTransformCallbackFuture> CallbackTransform(const TExprNode::TPtr& input,
        TExprNode::TPtr& output, TExprContext& ctx)
    {
        YQL_ENSURE(input->Type() == TExprNode::Callable);
        output = input;

        if (input->Content() == "Pull") {
            auto pullInput = input->Child(0);

            if (auto maybeNth = TMaybeNode<TCoNth>(pullInput)) {
                ui32 index = FromString<ui32>(maybeNth.Cast().Index().Value());

                if (auto maybeExecQuery = maybeNth.Tuple().Maybe<TCoRight>().Input().Maybe<TKiExecDataQuery>()) {
                    return RunResOrPullForExec(TResOrPullBase(input), maybeExecQuery.Cast(), ctx, index);
                }
            }
        }

        if (input->Content() == "Result") {
            auto result = TMaybeNode<TResult>(input).Cast();

            if (auto maybeNth = result.Input().Maybe<TCoNth>()) {
                if (auto maybeExecQuery = maybeNth.Tuple().Maybe<TCoRight>().Input().Maybe<TKiExecDataQuery>()) {
                    input->SetState(TExprNode::EState::ExecutionComplete);
                    input->SetResult(ctx.NewWorld(input->Pos()));
                    return SyncOk();
                }
            }

            NKikimrMiniKQL::TType resultType;
            TString program;
            TStatus status = GetLambdaBody(result.Input().Ptr(), resultType, ctx, program);
            if (status.Level != TStatus::Ok) {
                return SyncStatus(status);
            }

            auto literalResult = Gateway->ExecuteLiteralInstant(program, SessionCtx->Config().GetDefaultLangVer(), resultType, SessionCtx->Query().QueryData->GetAllocState());

            if (!literalResult.Success()) {
                for (const auto& issue : literalResult.Issues()) {
                    ctx.AddError(issue);
                }
                input->SetState(TExprNode::EState::Error);
                return SyncError();
            }

            auto yson = literalResult.BinaryResult;
            output = input;
            input->SetState(TExprNode::EState::ExecutionComplete);
            input->SetResult(ctx.NewAtom(input->Pos(), yson));
            return SyncOk();
        }
        if (input->Content() == ConfigureName) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto configure = TCoConfigure(input);
            auto clusterName = TString(configure.DataSource().Arg(1).Cast<TCoAtom>().Value());
            if (configure.Arg(2).Cast<TCoAtom>().Value() == TStringBuf("Attr")) {
                auto name = TString(configure.Arg(3).Cast<TCoAtom>().Value());
                TMaybe<TString> value;
                if (configure.Args().Count() == 5) {
                    value = TString(configure.Arg(4).Cast<TCoAtom>().Value());
                }

                if (!SessionCtx->Config().Dispatch(clusterName, name, value, NCommon::ISettingDispatcher::EStage::RUNTIME, NCommon::GetErrorCallback(input->Pos(), ctx))) {
                    return SyncError();
                };
            }

            input->SetState(TExprNode::EState::ExecutionComplete);
            input->SetResult(ctx.NewWorld(input->Pos()));
            return SyncOk();
        }

        if (input->Content() == "ClustersList") {
            if (!EnsureNotPrepare("ClustersList", input->Pos(), SessionCtx->Query(), ctx)) {
                return SyncError();
            }

            auto clusters = Gateway->GetClusters();
            Sort(clusters);

            auto ysonFormat = (NYson::EYsonFormat)FromString<ui32>(input->Child(0)->Content());
            TStringStream out;
            NYson::TYsonWriter writer(&out, ysonFormat);
            writer.OnBeginList();

            for (auto& cluster : clusters) {
                writer.OnListItem();
                writer.OnStringScalar(cluster);
            }

            writer.OnEndList();

            input->SetState(TExprNode::EState::ExecutionComplete);
            input->SetResult(ctx.NewAtom(input->Pos(), out.Str()));
            return SyncOk();
        }

        if (input->Content() == "KiReadTableList!" || input->Content() == "KiReadTableScheme!") {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            input->SetState(TExprNode::EState::ExecutionComplete);
            input->SetResult(ctx.NewWorld(input->Pos()));
            return SyncOk();
        }

        ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), TStringBuilder()
            << "(Kikimr DataSource) Failed to execute node: " << input->Content()));
        return SyncError();
    }

private:
    static TExprNode::TPtr GetResOrPullResult(const TExprNode& node, const IDataProvider::TFillSettings& fillSettings,
        const Ydb::ResultSet& resultValue, TExprContext& ctx)
    {
        TColumnOrder columnHints(NCommon::GetResOrPullColumnHints(node));

        auto protoValue = &resultValue;
        YQL_ENSURE(resultValue.GetArena());
        YQL_ENSURE(fillSettings.Format == IDataProvider::EResultFormat::Custom);
        YQL_ENSURE(fillSettings.FormatDetails == KikimrMkqlProtoFormat);

        TVector<char> buffer(protoValue->ByteSize());
        Y_PROTOBUF_SUPPRESS_NODISCARD protoValue->SerializeToArray(buffer.data(), buffer.size());
        return ctx.NewAtom(node.Pos(), TStringBuf(buffer.data(), buffer.size()));
    }

    std::pair<IGraphTransformer::TStatus, TAsyncTransformCallbackFuture> RunResOrPullForExec(TResOrPullBase res,
        TExprBase exec, TExprContext& ctx, ui32 resultIndex)
    {
        auto requireStatus = RequireChild(res.Ref(), 0);
        if (requireStatus.Level != TStatus::Ok) {
            return SyncStatus(requireStatus);
        }

        if (NCommon::HasResOrPullOption(res.Ref(), "ref")) {
            ctx.AddError(TIssue(ctx.GetPosition(res.Pos()), TStringBuilder()
                << "refselect isn't supported for Kikimr provider."));
            return SyncError();
        }

        IDataProvider::TFillSettings fillSettings = NCommon::GetFillSettings(res.Ref());

        if (SessionCtx->Query().Type == EKikimrQueryType::Script) {
            if (fillSettings.Discard) {
                ctx.AddError(YqlIssue(ctx.GetPosition(res.Pos()), TIssuesIds::KIKIMR_BAD_OPERATION, TStringBuilder()
                    << "DISCARD not supported in YDB scripts"));
                return SyncError();
            }
        }
        if (!SessionCtx->Config().GetEnableDiscardSelect() && SessionCtx->Query().Type == EKikimrQueryType::Query) {
            if (fillSettings.Discard) {
                ctx.AddError(YqlIssue(ctx.GetPosition(res.Pos()), TIssuesIds::KIKIMR_BAD_OPERATION, TStringBuilder()
                    << "DISCARD not supported in YDB queries"));
                return SyncError();
            }
        }

        auto* runResult = SessionCtx->Query().Results.FindPtr(exec.Ref().UniqueId());
        if (!runResult) {
            ctx.AddError(TIssue(ctx.GetPosition(exec.Pos()), TStringBuilder() << "KiExecute run result not found."));
            return SyncError();
        }

        if (SessionCtx->Query().PrepareOnly) {
            res.Ptr()->SetResult(ctx.NewWorld(res.Pos()));
            return SyncOk();
        }

        Y_ABORT_UNLESS(resultIndex < runResult->Results.size());
        auto resultValue = runResult->Results[resultIndex];
        YQL_ENSURE(resultValue);

        auto resResultNode = GetResOrPullResult(res.Ref(), fillSettings, *resultValue, ctx);

        res.Ptr()->SetResult(std::move(resResultNode));
        return SyncOk();
    }

private:
    TIntrusivePtr<IKikimrGateway> Gateway;
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
    TTypeAnnotationContext& TypesCtx;
};

template <class TKiObject, class TSettings>
class TObjectModifierTransformer {
private:
    TIntrusivePtr<IKikimrGateway> Gateway;
    TString ActionInfo;
protected:
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
    virtual TFuture<IKikimrGateway::TGenericResult> DoExecute(const TString& cluster, const TSettings& settings) = 0;
    TIntrusivePtr<IKikimrGateway> GetGateway() const {
        return Gateway;
    }
public:
    TObjectModifierTransformer(const TString& actionInfo, TIntrusivePtr<IKikimrGateway> gateway, TIntrusivePtr<TKikimrSessionContext> sessionCtx)
        : Gateway(gateway)
        , ActionInfo(actionInfo)
        , SessionCtx(sessionCtx)
    {
    }

    std::pair<IGraphTransformer::TStatus, TAsyncTransformCallbackFuture> Execute(const TKiObject& kiObject, const TExprNode::TPtr& input, TExprContext& /*ctx*/) {
        auto requireStatus = RequireChild(*input, 0);
        if (requireStatus.Level != IGraphTransformer::TStatus::Ok) {
            return SyncStatus(requireStatus);
        }

        auto cluster = TString(kiObject.DataSink().Cluster());
        TSettings settings;
        if (!settings.DeserializeFromKi(kiObject)) {
            return SyncError();
        }

        auto future = DoExecute(cluster, settings);
        return WrapFuture(future,
            [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing " + ActionInfo + " " + kiObject.TypeId());
    }
};

class TUpsertObjectTransformer: public TObjectModifierTransformer<TKiUpsertObject, TUpsertObjectSettings> {
private:
    using TBase = TObjectModifierTransformer<TKiUpsertObject, TUpsertObjectSettings>;
protected:
    virtual TFuture<IKikimrGateway::TGenericResult> DoExecute(const TString& cluster, const TUpsertObjectSettings& settings) override {
        return GetGateway()->UpsertObject(cluster, settings);
    }
public:
    using TBase::TBase;
};

class TCreateObjectTransformer: public TObjectModifierTransformer<TKiCreateObject, TCreateObjectSettings> {
private:
    using TBase = TObjectModifierTransformer<TKiCreateObject, TCreateObjectSettings>;
protected:
    virtual TFuture<IKikimrGateway::TGenericResult> DoExecute(const TString& cluster, const TCreateObjectSettings& settings) override {
        return GetGateway()->CreateObject(cluster, settings);
    }
public:
    using TBase::TBase;
};

class TAlterObjectTransformer: public TObjectModifierTransformer<TKiAlterObject, TAlterObjectSettings> {
private:
    using TBase = TObjectModifierTransformer<TKiAlterObject, TAlterObjectSettings>;
protected:
    virtual TFuture<IKikimrGateway::TGenericResult> DoExecute(const TString& cluster, const TAlterObjectSettings& settings) override {
        return GetGateway()->AlterObject(cluster, settings);
    }
public:
    using TBase::TBase;
};

class TDropObjectTransformer: public TObjectModifierTransformer<TKiDropObject, TDropObjectSettings> {
private:
    using TBase = TObjectModifierTransformer<TKiDropObject, TDropObjectSettings>;
protected:
    virtual TFuture<IKikimrGateway::TGenericResult> DoExecute(const TString& cluster, const TDropObjectSettings& settings) override {
        return GetGateway()->DropObject(cluster, settings);
    }
public:
    using TBase::TBase;
};

template <class TKiObject>
class TSecretTransformer {
private:
    TIntrusivePtr<IKikimrGateway> Gateway;
    TString ActionInfo;
protected:
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
    virtual TFuture<IKikimrGateway::TGenericResult> DoExecute(const TString& cluster, const TSecretSettings& settings) = 0;
    TIntrusivePtr<IKikimrGateway> GetGateway() const {
        return Gateway;
    }
public:
    TSecretTransformer(const TString& actionInfo, TIntrusivePtr<IKikimrGateway> gateway, TIntrusivePtr<TKikimrSessionContext> sessionCtx)
        : Gateway(gateway)
        , ActionInfo(actionInfo)
        , SessionCtx(sessionCtx)
    {
    }

    std::pair<IGraphTransformer::TStatus, TAsyncTransformCallbackFuture> Execute(const TKiObject& kiObject, const TExprNode::TPtr& input) {
        auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != IGraphTransformer::TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(kiObject.DataSink().Cluster());
            auto settings = ParseSecretSettings(kiObject);

            auto future = DoExecute(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing " + ActionInfo);
    }
};

class TCreateSecretTransformer: public TSecretTransformer<TKiCreateSecret> {
private:
    using TBase = TSecretTransformer<TKiCreateSecret>;
protected:
    virtual TFuture<IKikimrGateway::TGenericResult> DoExecute(const TString& cluster, const TSecretSettings& settings) override {
        return GetGateway()->CreateSecret(cluster, settings);
    }
public:
    using TBase::TBase;
};

class TAlterSecretTransformer: public TSecretTransformer<TKiAlterSecret> {
private:
    using TBase = TSecretTransformer<TKiAlterSecret>;
protected:
    virtual TFuture<IKikimrGateway::TGenericResult> DoExecute(const TString& cluster, const TSecretSettings& settings) override {
        return GetGateway()->AlterSecret(cluster, settings);
    }
public:
    using TBase::TBase;
};

class TDropSecretTransformer: public TSecretTransformer<TKiDropSecret> {
private:
    using TBase = TSecretTransformer<TKiDropSecret>;
protected:
    virtual TFuture<IKikimrGateway::TGenericResult> DoExecute(const TString& cluster, const TSecretSettings& settings) override {
        return GetGateway()->DropSecret(cluster, settings);
    }
public:
    using TBase::TBase;
};

bool ParseCompressionSettings(
    const TExprList& columnSource,
    NKikimrKqp::TKqpColumnMetadataProto* columnDest,
    TExprContext& ctx) {

    auto compression = columnDest->MutableCompression();
    const auto settings = columnSource.Item(1).Cast<TExprList>();
    for (const auto setting : settings) {
        const auto sKV = setting.Cast<TExprList>();
        const auto key = sKV.Item(0).Cast<TCoAtom>().Value();
        const auto& settingVal = sKV.Item(1).Ref();
        if (key == "algorithm" && settingVal.IsCallable("String")) {
            const auto algoVal = settingVal.Child(0)->Content();
            if (algoVal != "lz4" && algoVal != "zstd" && algoVal != "off") {
                ctx.AddError(TIssue(ctx.GetPosition(settingVal.Pos()), TStringBuilder()
                    << "Unknown compression algorithm: " << algoVal));
                return false;
            }
            compression->SetAlgorithm(TString(algoVal));
        } else if (key == "level" && (settingVal.IsCallable("Uint64") || settingVal.IsCallable("Int64"))) {
            compression->SetLevel(FromString<i64>(settingVal.Child(0)->Content()));
        } else {
            ctx.AddError(TIssue(ctx.GetPosition(sKV.Pos()), TStringBuilder()
                << " Column: \"" << columnDest->GetName()
                << "\". Setting: \"" << key
                << "\". Only algorithm and level settings supported for column COMPRESSION"));
            return false;
        }
    }

    if (compression->HasLevel() && !compression->HasAlgorithm()) {
        ctx.AddError(TIssue(ctx.GetPosition(settings.Pos()), TStringBuilder()
            << "compression level specified without an algorithm"));
        return false;
    }

    return true;
}

class TKiSinkCallableExecutionTransformer : public TAsyncCallbackTransformer<TKiSinkCallableExecutionTransformer> {
public:
    TKiSinkCallableExecutionTransformer(
        TIntrusivePtr<IKikimrGateway> gateway,
        TIntrusivePtr<TKikimrSessionContext> sessionCtx,
        TIntrusivePtr<IKikimrQueryExecutor> queryExecutor,
        const NKikimr::NExternalSource::IExternalSourceFactory::TPtr& externalSourceFactory)
        : Gateway(gateway)
        , SessionCtx(sessionCtx)
        , QueryExecutor(queryExecutor)
        , ExternalSourceFactory(externalSourceFactory) {}

    ~TKiSinkCallableExecutionTransformer() override {
        ValidationCancellation.request_stop();
    }

    void Rewind() override {
        ValidationCancellation.request_stop();
        ValidationCancellation = std::stop_source(std::nostopstate);
        TAsyncCallbackTransformer::Rewind();
    }

    std::pair<TStatus, TAsyncTransformCallbackFuture> CallbackTransform(const TExprNode::TPtr& input,
        TExprNode::TPtr& output, TExprContext& ctx)
    {
        YQL_ENSURE(input->Type() == TExprNode::Callable);
        output = input;

        if (auto maybeCommit = TMaybeNode<TCoCommit>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            if (SessionCtx->HasTx()) {
                auto settings = NCommon::ParseCommitSettings(maybeCommit.Cast(), ctx);
                if (settings.Mode && settings.Mode.Cast().Value() == KikimrCommitModeScheme()) {
                    SessionCtx->Tx().Finish();
                }
            }

            input->SetState(TExprNode::EState::ExecutionComplete);
            input->SetResult(ctx.NewWorld(input->Pos()));
            return SyncOk();
        }

        if (auto maybeExecQuery = TMaybeNode<TKiExecDataQuery>(input)) {
            auto requireStatus = RequireChild(*input, TKiExecDataQuery::idx_World);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            return RunKiExecDataQuery(ctx, maybeExecQuery.Cast());
        }

        if (TMaybeNode<TCoNth>(input)) {
            input->SetState(TExprNode::EState::ExecutionComplete);
            input->SetResult(ctx.NewWorld(input->Pos()));
            return SyncOk();
        }

        if (auto maybeAlterDatabase = TMaybeNode<TKiAlterDatabase>(input)) {
            auto requireStatus = RequireChild(*input, TKiExecDataQuery::idx_World);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeAlterDatabase.Cast().DataSink().Cluster());
            TAlterDatabaseSettings alterDatabaseSettings = ParseAlterDatabaseSettings(maybeAlterDatabase.Cast());

            auto future = Gateway->AlterDatabase(cluster, alterDatabaseSettings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing ALTER DATABASE");
        }

        if (auto maybeTruncateTable = TMaybeNode<TKiTruncateTable>(input)) {
            auto requireStatus = RequireChild(*input, TKiExecDataQuery::idx_World);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeTruncateTable.Cast().DataSink().Cluster());
            TTruncateTableSettings truncateTableSettings = ParseTruncateTableSettings(maybeTruncateTable.Cast());

            auto future = Gateway->TruncateTable(cluster, truncateTableSettings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing TRUNCATE TABLE");
        }

        if (auto maybeCreate = TMaybeNode<TKiCreateTable>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeCreate.Cast().DataSink().Cluster());
            auto& table = SessionCtx->Tables().GetTable(cluster, TString(maybeCreate.Cast().Table()));

            auto tableTypeItem = table.Metadata->TableType;
            if (tableTypeItem == ETableType::ExternalTable && !SessionCtx->Config().FeatureFlags.GetEnableExternalDataSources()) {
                ctx.AddError(TIssue(ctx.GetPosition(input->Pos()),
                    TStringBuilder() << "External tables are disabled. Please contact your system administrator to enable it"));
                return SyncError();
            }

            if ((tableTypeItem == ETableType::Unknown || tableTypeItem == ETableType::Table) && !ApplyDdlOperation(cluster, input->Pos(), table.Metadata->Name, TYdbOperation::CreateTable, ctx)) {
                return SyncError();
            }

            NThreading::TFuture<IKikimrGateway::TGenericResult> future;
            bool isColumn = (table.Metadata->StoreType == EStoreType::Column);
            bool existingOk = (maybeCreate.ExistingOk().Cast().Value() == "1");
            switch (tableTypeItem) {
                case ETableType::ExternalTable: {
                    future = CreateExternalTable(cluster, maybeCreate.Cast(), table.Metadata->TableSettings);
                    break;
                }
                case ETableType::TableStore: {
                    if (!isColumn) {
                        ctx.AddError(TIssue(ctx.GetPosition(input->Pos()),
                            TStringBuilder() << "TABLESTORE with not COLUMN store"));
                        return SyncError();
                    }
                    future = Gateway->CreateTableStore(cluster, ParseCreateTableStoreSettings(maybeCreate.Cast(), *table.Metadata), existingOk);
                    break;
                }
                case ETableType::Table:
                case ETableType::Unknown: {
                    future = isColumn ? Gateway->CreateColumnTable(table.Metadata, true, existingOk)
                        : Gateway->CreateTable(table.Metadata, true, existingOk);
                    break;
                }
            }

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                    Y_UNUSED(res);
                    auto resultNode = ctx.NewWorld(input->Pos());
                    return resultNode;
                }, GetCreateTableDebugString(tableTypeItem));
        }

        if (auto maybeDrop = TMaybeNode<TKiDropTable>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }
            auto cluster = TString(maybeDrop.Cast().DataSink().Cluster());
            TString tableName = TString(maybeDrop.Cast().Table());
            auto& table = SessionCtx->Tables().GetTable(cluster, tableName);
            auto tableTypeString = TString(maybeDrop.Cast().TableType());
            auto tableTypeItem = GetTableTypeFromString(tableTypeString);
            switch (tableTypeItem) {
                case ETableType::Table:
                    if (!ApplyDdlOperation(cluster, input->Pos(), tableName, TYdbOperation::DropTable, ctx)) {
                        return SyncError();
                    }
                    break;
                case ETableType::TableStore:
                case ETableType::ExternalTable:
                    break;
                case ETableType::Unknown:
                    ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), TStringBuilder() << "Unsupported table type " << tableTypeString));
                    return SyncError();
            }

            if (tableTypeItem == ETableType::ExternalTable && !SessionCtx->Config().FeatureFlags.GetEnableExternalDataSources()) {
                ctx.AddError(TIssue(ctx.GetPosition(input->Pos()),
                    TStringBuilder() << "External table are disabled. Please contact your system administrator to enable it"));
                return SyncError();
            }

            bool missingOk = (maybeDrop.MissingOk().Cast().Value() == "1");

            NThreading::TFuture<IKikimrGateway::TGenericResult> future;
            switch (tableTypeItem) {
                case ETableType::Table:
                    future = Gateway->DropTable(table.Metadata->Cluster, TDropTableSettings{.Table = table.Metadata->Name, .SuccessOnNotExist = missingOk});
                    if (missingOk) {
                        future = future.Apply([](const NThreading::TFuture<IKikimrGateway::TGenericResult>& res) {
                            auto operationResult = res.GetValue();
                            bool pathNotExist = false;
                            for (const auto& issue : operationResult.Issues()) {
                                WalkThroughIssues(issue, false, [&pathNotExist](const NYql::TIssue& issue, int level) {
                                    Y_UNUSED(level);
                                    pathNotExist |= (issue.GetCode() == NKikimrIssues::TIssuesIds::PATH_NOT_EXIST);
                                });
                            }
                            return pathNotExist ? CreateDummySuccess() : res;
                        });
                    }
                    break;
                case ETableType::TableStore:
                    future = Gateway->DropTableStore(cluster, ParseDropTableStoreSettings(maybeDrop.Cast()), missingOk);
                    break;
                case ETableType::ExternalTable:
                    future = Gateway->DropExternalTable(cluster, ParseDropExternalTableSettings(maybeDrop.Cast()), missingOk);
                    break;
                case ETableType::Unknown:
                    ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), TStringBuilder() << "Unsupported table type " << tableTypeString));
                    return SyncError();
            }

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                    Y_UNUSED(res);
                    auto resultNode = ctx.NewWorld(input->Pos());
                    return resultNode;
                }, GetDropTableDebugString(tableTypeItem));
        }

        if (auto maybeAlter = TMaybeNode<TKiAlterTable>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeAlter.Cast().DataSink().Cluster());
            auto& table = SessionCtx->Tables().GetTable(cluster, TString(maybeAlter.Cast().Table()));

            if (!ApplyDdlOperation(cluster, input->Pos(), table.Metadata->Name, TYdbOperation::AlterTable, ctx)) {
                return SyncError();
            }

            ui64 alterTableFlags = 0; //additional flags to pass options without public api modification
            NKikimrKqp::TKqpAlterTableRequest alterTableRequest;
            alterTableRequest.set_path(table.Metadata->Name);

            NKikimrIndexBuilder::TIndexBuildSettings indexBuildSettings;
            indexBuildSettings.set_source_path(table.Metadata->Name);
            bool hasGeneratedColumns = false;

            auto applyLocalBloomNgramFilterIndex = [](Ydb::Table::LocalBloomNgramFilterIndex* proto,
                                                           const TIndexDescription::TLocalBloomNgramFilterDescription& desc) -> decltype(auto) {
                if (desc.NgramSize) {
                    proto->set_ngram_size(*desc.NgramSize);
                }

                if (desc.FalsePositiveProbability) {
                    proto->set_false_positive_probability(*desc.FalsePositiveProbability);
                }

                if (desc.CaseSensitive) {
                    proto->set_case_sensitive(*desc.CaseSensitive);
                }
            };

            for (auto action : maybeAlter.Cast().Actions()) {
                auto name = action.Name().Value();
                if (name == "renameTo") {
                    auto destination = action.Value().Cast<TCoAtom>().StringValue();
                    auto future = Gateway->RenameTable(table.Metadata->Name, destination, cluster);
                    return WrapFuture(future,
                        [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                            Y_UNUSED(res);
                            auto resultNode = ctx.NewWorld(input->Pos());
                            return resultNode;
                        });
                } else if (name == "addColumns") {
                    auto listNode = action.Value().Cast<TExprList>();
                    for (size_t i = 0; i < listNode.Size(); ++i) {
                        auto add_column = alterTableRequest.add_add_columns();
                        auto item = listNode.Item(i);
                        auto columnTuple = item.Cast<TExprList>();
                        auto columnName = columnTuple.Item(0).Cast<TCoAtom>();
                        add_column->SetName(TString(columnName));

                        auto typeNode = columnTuple.Item(1);
                        auto columnType = typeNode.Ref().GetTypeAnn();
                        auto type = columnType->Cast<TTypeExprType>()->GetType();
                        const bool isNonOptionalType = type->GetKind() != ETypeAnnotationKind::Optional
                            && type->GetKind() != ETypeAnnotationKind::Pg; // pg types always optional
                        auto actualType = type->GetKind() == ETypeAnnotationKind::Optional
                            ? type->Cast<TOptionalExprType>()->GetItemType()
                            : type;

                        TString error;
                        if (!SetColumnType(actualType, isNonOptionalType, *add_column, error)) {
                            ctx.AddError(TIssue(ctx.GetPosition(columnName.Pos()), error));
                            return SyncError();
                        }

                        ::NKikimrIndexBuilder::TColumnBuildSetting* columnBuild = nullptr;
                        bool hasDefaultValue = false;
                        bool hasNotNullConstraint = false;

                        if (columnTuple.Size() > 2) {
                            auto columnConstraints = columnTuple.Item(2).Cast<TCoNameValueTuple>();
                            for (const auto& constraint: columnConstraints.Value().Cast<TCoNameValueTupleList>()) {
                                if (constraint.Name().Value() == "serial") {
                                    ctx.AddError(TIssue(ctx.GetPosition(constraint.Pos()),
                                        "Column addition with serial data type is unsupported"));
                                    return SyncError();
                                } else if (constraint.Name().Value() == "generated") {
                                    const TGeneratedColumnConstraint value(constraint.Value().Cast().Ref());
                                    if (!value.HasDependencies()) {
                                        ctx.AddError(YqlIssue(ctx.GetPosition(constraint.Pos()), TIssuesIds::KIKIMR_BAD_REQUEST,
                                            "Missing validated dependencies for the generated column"));
                                        return SyncError();
                                    }
                                    if (value.IsStored()) {
                                        ctx.AddError(TIssue(ctx.GetPosition(constraint.Pos()),
                                            "Adding STORED GENERATED columns is not supported"));
                                        return SyncError();
                                    }

                                    hasGeneratedColumns = true;
                                    add_column->SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_EXPRESSION);
                                    auto& generated = *add_column->MutableDefaultFromExpression();
                                    generated.SetExprText(TString(value.Expression()));
                                    generated.SetExprTextVersion(TDefaultExpressionColumnInfo::CurrentExprTextVersion);
                                    generated.SetStored(false);
                                    generated.SetWritable(false);
                                    for (const auto& dependency : value.Dependencies()) {
                                        generated.AddDependencies(TString(dependency->Content()));
                                    }
                                } else if (constraint.Name().Value() == "default") {
                                    if (IsYqlNullExprNode(constraint.Value().Cast())) {
                                        continue;
                                    }

                                    if (table.Metadata->Kind == EKikimrTableKind::Olap) {
                                        if (!NKikimr::AppData()->FeatureFlags.GetEnableCsDefaultValues()) {
                                            ctx.AddError(TIssue(ctx.GetPosition(constraint.Pos()),
                                                "Default values for column tables are disabled"));
                                            return SyncError();
                                        }
                                        auto err = FillLiteralProto(constraint.Value().Cast(), actualType, *add_column->MutableDefaultFromLiteral());
                                        if (err) {
                                            ctx.AddError(TIssue(ctx.GetPosition(constraint.Pos()), err.value()));
                                            return SyncError();
                                        }
                                        add_column->SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_LITERAL);
                                        hasDefaultValue = true;
                                        continue;
                                    }

                                    if (columnBuild == nullptr) {
                                        columnBuild = indexBuildSettings.mutable_column_build_operation()->add_column();
                                    }

                                    columnBuild->SetColumnName(TString(columnName));
                                    auto err = FillLiteralProto(constraint.Value().Cast(), actualType, *columnBuild->mutable_default_from_literal());
                                    if (err) {
                                        ctx.AddError(TIssue(ctx.GetPosition(constraint.Pos()), err.value()));
                                        return SyncError();
                                    }

                                    hasDefaultValue = true;

                                } else if (constraint.Name().Value() == "not_null") {
                                    hasNotNullConstraint = true;
                                }
                            }
                        }

                        const bool isGenerated = add_column->HasDefaultFromExpression();
                        if (hasNotNullConstraint && !isGenerated && !table.Metadata->IsOlap()) {
                            if (columnBuild == nullptr) {
                                columnBuild = indexBuildSettings.mutable_column_build_operation()->add_column();
                            }
                            columnBuild->SetNotNull(true);
                        }

                        // Auto-bind ALTER ADD COLUMN __ydb_row_id Uint64 NOT NULL to a server-side
                        // sequence: __ydb_row_id is a reserved name for the fulltext UseRowIdAsDocId
                        // opt-in (NFulltext::RowIdColumn). The schemeshard creates the sequence,
                        // backfills existing rows via the column-build scan, and bit-reverses
                        // each value to spread inserts across posting-table shards.
                        if (hasNotNullConstraint && !hasDefaultValue && !isGenerated
                            && TString(columnName.Value()) == NKikimr::NTableIndex::NFulltext::RowIdColumn
                            && actualType->GetKind() == ETypeAnnotationKind::Data
                            && actualType->Cast<TDataExprType>()->GetName() == "Uint64")
                        {
                            if (columnBuild == nullptr) {
                                columnBuild = indexBuildSettings.mutable_column_build_operation()->add_column();
                            }
                            // Name the column even if an earlier constraint allocated the build setting.
                            columnBuild->SetColumnName(TString(columnName));
                            columnBuild->SetNotNull(true);
                            columnBuild->set_default_from_sequence(
                                NKikimr::NTableIndex::NFulltext::RowIdSequenceName);
                            columnBuild->set_bit_reverse_sequence_value(true);
                            columnBuild->mutable_default_from_literal()->mutable_type()->set_type_id(Ydb::Type::UINT64);
                            hasDefaultValue = true;
                        }

                        if (isGenerated) {
                            add_column->SetNotNull(hasNotNullConstraint || isNonOptionalType);
                        }

                        if (hasNotNullConstraint && !hasDefaultValue && !isGenerated) {
                            ctx.AddError(
                                YqlIssue(ctx.GetPosition(columnTuple.Pos()),
                                    TIssuesIds::KIKIMR_BAD_REQUEST,
                                    "Cannot add not null column without default value"));
                            return SyncError();
                        }

                        if (hasNotNullConstraint && hasDefaultValue) {
                            const Ydb::TypedValue& literal = columnBuild
                                ? columnBuild->default_from_literal()
                                : add_column->GetDefaultFromLiteral();
                            if (literal.value().has_null_flag_value()) {
                                ctx.AddError(YqlIssue(ctx.GetPosition(columnTuple.Pos()), TIssuesIds::KIKIMR_BAD_REQUEST,
                                    "Cannot add not null column with NULL default value"));
                                return SyncError();
                            }
                        }

                        for (size_t itemIdx = 3; itemIdx < columnTuple.Size(); ++itemIdx) {
                            auto columnItem = columnTuple.Item(itemIdx);
                            if (!columnItem.Maybe<TExprList>()) {
                                continue;
                            }
                            const auto exprs = columnItem.Cast<TExprList>();
                            if (exprs.Size() > 1 && exprs.Item(0).Cast<TCoAtom>().Value() == "columnCompression") {
                                if (!ParseCompressionSettings(exprs, add_column, ctx)) {
                                    return SyncError();
                                }
                            } else if (exprs.Size() > 1 && exprs.Item(0).Cast<TCoAtom>().Value() == "columnEncoding") {
                                if (!ParseEncodingSettings(exprs, add_column, ctx, table.Metadata->Kind)) {
                                    return SyncError();
                                }
                            } else {
                                auto families = columnItem.Cast<TCoAtomList>();
                                if (table.Metadata->IsOlap() && families.Size() > 0) {
                                    ctx.AddError(TIssue(ctx.GetPosition(families.Pos()),
                                        "Column FAMILY is not supported for column tables"));
                                    return SyncError();
                                }
                                if (families.Size() > 1) {
                                    ctx.AddError(TIssue(ctx.GetPosition(families.Pos()),
                                        "Unsupported number of families"));
                                    return SyncError();
                                }

                                for (auto family : families) {
                                    add_column->AddFamily(TString(family.Value()));
                                }

                                if (columnBuild) {
                                    for (auto family : families) {
                                        columnBuild->SetFamily(TString(family.Value()));
                                    }
                                }
                            }
                        }
                    }
                } else if (name == "dropColumns") {
                    auto listNode = action.Value().Cast<TCoAtomList>();
                    for (auto dropColumn : listNode) {
                        alterTableRequest.add_drop_columns(TString(dropColumn.Value()));
                    }
                } else if (name == "alterColumns") {
                    std::vector<TString> notNullColumns;
                    auto listNode = action.Value().Cast<TExprList>();

                    THashSet<TString> generatedColumns;
                    THashSet<TString> virtualGeneratedColumns;
                    THashSet<TString> generatedDependencyColumns;

                    for (const auto& [genName, genMeta] : table.Metadata->Columns) {
                        if (!genMeta.IsDefaultFromExpression() || !genMeta.DefaultExpression->IsGenerated()) {
                            continue;
                        }

                        generatedColumns.insert(genName);
                        if (!genMeta.DefaultExpression->Stored) {
                            virtualGeneratedColumns.insert(genName);
                        }

                        for (const auto& dep : genMeta.DefaultExpression->Dependencies) {
                            generatedDependencyColumns.insert(dep);
                        }
                    }

                    for (size_t i = 0; i < listNode.Size(); ++i) {
                        auto item = listNode.Item(i);
                        auto columnTuple = item.Cast<TExprList>();
                        auto columnName = columnTuple.Item(0).Cast<TCoAtom>();
                        auto alterColumnList = columnTuple.Item(1).Cast<TExprList>();
                        auto alterColumnAction = TString(alterColumnList.Item(0).Cast<TCoAtom>());

                        auto alter_columns = alterTableRequest.add_alter_columns();
                        alter_columns->SetName(TString(columnName));

                        const TString columnNameStr(columnName.Value());
                        const bool isGenerated = generatedColumns.contains(columnNameStr);
                        const bool isGeneratedDependency = generatedDependencyColumns.contains(columnNameStr);

                        if (alterColumnAction == "changeColumnConstraints" && (isGenerated || isGeneratedDependency)) {
                            ctx.AddError(TIssue(ctx.GetPosition(columnName.Pos()), TStringBuilder()
                                << "Cannot alter the NOT NULL constraint of column " << columnNameStr
                                << (isGenerated ? ": it is a GENERATED column" : ": it is referenced by a GENERATED column")));
                            return SyncError();
                        }

                        if ((alterColumnAction == "setDefault" || alterColumnAction == "setDefaultValue"
                            || alterColumnAction == "dropDefault") && isGenerated)
                        {
                            ctx.AddError(TIssue(ctx.GetPosition(columnName.Pos()), TStringBuilder()
                                << "Cannot alter the DEFAULT of GENERATED column " << columnNameStr));
                            return SyncError();
                        }

                        if ((alterColumnAction == "setFamily" || alterColumnAction == "changeEncoding" ||
                            alterColumnAction == "changeCompression") && virtualGeneratedColumns.contains(columnNameStr))
                        {
                            ctx.AddError(TIssue(ctx.GetPosition(columnName.Pos()), TStringBuilder()
                                << "Cannot alter the column family, encoding or compression of VIRTUAL GENERATED column "
                                << columnNameStr));
                            return SyncError();
                        }

                        if (alterColumnAction == "setDefault") {
                            auto setDefault = alterColumnList.Item(1).Cast<TCoAtomList>();
                            if (setDefault.Size() == 1) {
                                auto defaultExpr = TString(setDefault.Item(0).Cast<TCoAtom>());
                                if (defaultExpr != "Null") {
                                    ctx.AddError(TIssue(ctx.GetPosition(setDefault.Pos()),
                                        TStringBuilder() << "Unsupported value to set default: " << defaultExpr));
                                    return SyncError();
                                }
                                alter_columns->SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_NULL);
                            } else {
                                auto func = TString(setDefault.Item(0).Cast<TCoAtom>());
                                auto arg = TString(setDefault.Item(1).Cast<TCoAtom>());
                                if (func != "nextval") {
                                    ctx.AddError(TIssue(ctx.GetPosition(setDefault.Pos()),
                                        TStringBuilder() << "Unsupported function to set default: " << func));
                                    return SyncError();
                                }
                                alter_columns->SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_SEQUENCE);
                                alter_columns->SetDefaultFromSequence(arg);
                            }
                        } else if (alterColumnAction == "setFamily") {
                            if (table.Metadata->IsOlap()) {
                                ctx.AddError(TIssue(ctx.GetPosition(alterColumnList.Pos()),
                                    "Column FAMILY is not supported for column tables"));
                                return SyncError();
                            }
                            auto families = alterColumnList.Item(1).Cast<TCoAtomList>();
                            if (families.Size() > 1) {
                                ctx.AddError(TIssue(ctx.GetPosition(families.Pos()),
                                    "Unsupported number of families"));
                                return SyncError();
                            }
                            for (auto family : families) {
                                alter_columns->AddFamily(TString(family.Value()));
                            }
                        } else if (alterColumnAction == "changeColumnConstraints") {
                            auto constraintsList = alterColumnList.Item(1).Cast<TExprList>();

                            if (constraintsList.Size() != 1) {
                                ctx.AddError(TIssue(ctx.GetPosition(constraintsList.Pos()), TStringBuilder()
                                    << "\". Several column constrains for a single column are not yet supported"));
                                return SyncError();
                            }

                            auto constraint = constraintsList.Item(0).Cast<TCoAtomList>();

                            if (constraint.Size() != 1) {
                                ctx.AddError(TIssue(ctx.GetPosition(constraint.Pos()), TStringBuilder()
                                    << "changeColumnConstraints can get exactly one token \\in {\"drop_not_null\", \"set_not_null\"}"));
                                return SyncError();
                            }

                            auto value = constraint.Item(0).Cast<TCoAtom>();

                            if (value == "drop_not_null") {
                                alter_columns->SetNotNull(false);
                            } else if (value == "set_not_null") {
                                if (!SessionCtx->Config().FeatureFlags.GetEnableSetColumnConstraint()) {
                                    ctx.AddError(TIssue(ctx.GetPosition(constraintsList.Pos()), TStringBuilder()
                                        << "SET NOT NULL is currently not supported."));
                                    return SyncError();
                                } else {
                                    alterTableRequest.mutable_alter_columns()->RemoveLast();
                                    notNullColumns.push_back(TString(columnName));
                                }
                            } else {
                                ctx.AddError(TIssue(ctx.GetPosition(constraintsList.Pos()), TStringBuilder()
                                    << "Unknown operation in changeColumnConstraints"));
                                return SyncError();
                            }
                        } else if (alterColumnAction == "setDefaultValue") {
                            if (table.Metadata->Kind == EKikimrTableKind::Olap && !NKikimr::AppData()->FeatureFlags.GetEnableCsDefaultValues()) {
                                ctx.AddError(TIssue(ctx.GetPosition(alterColumnList.Pos()),
                                    "Default values for column tables are disabled"));
                                return SyncError();
                            }
                            if (table.Metadata->Kind == EKikimrTableKind::Olap) {
                                const auto* column = table.Metadata->Columns.FindPtr(columnNameStr);
                                if (!column) {
                                    ctx.AddError(TIssue(ctx.GetPosition(columnName.Pos()), TStringBuilder()
                                        << "Column " << columnNameStr << " does not exist"));
                                    return SyncError();
                                }
                                alter_columns->SetType(column->Type);
                                auto columnType = NKikimr::NScheme::ProtoColumnTypeFromTypeInfoMod(column->TypeInfo, column->TypeMod);
                                alter_columns->SetTypeId(columnType.TypeId);
                                if (columnType.TypeInfo) {
                                    *alter_columns->MutableTypeInfo() = *columnType.TypeInfo;
                                }
                            }

                            const auto setDefault = alterColumnList.Cast<TKiSetDefaultValue>();
                            auto defaultExpr = setDefault.Expression();

                            if (IsYqlNullExprNode(defaultExpr)) {
                                alter_columns->SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_NULL);
                                alter_columns->ClearDefaultFromLiteral();
                            } else {
                                if (auto maybeJust = defaultExpr.Maybe<TCoJust>()) {
                                    defaultExpr = maybeJust.Cast().Input();
                                }

                                if (!IsLiteralDefaultValue(defaultExpr)) {
                                    YQL_ENSURE(setDefault.SqlText());

                                    alter_columns->SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_EXPRESSION);
                                    auto* expression = alter_columns->MutableDefaultFromExpression();
                                    expression->SetExprText(TString(setDefault.SqlText().Cast().Value()));
                                    expression->SetExprTextVersion(TDefaultExpressionColumnInfo::CurrentExprTextVersion);
                                    expression->SetStored(true);
                                    expression->SetWritable(true);
                                } else {
                                    alter_columns->SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_LITERAL);
                                    const auto& literalType = RemoveOptionality(*defaultExpr.Ref().GetTypeAnn());
                                    auto err = FillLiteralProto(defaultExpr, &literalType, *alter_columns->MutableDefaultFromLiteral());
                                    if (err) {
                                        ctx.AddError(TIssue(ctx.GetPosition(defaultExpr.Pos()), *err));
                                        return SyncError();
                                    }
                                }
                            }
                        } else if (alterColumnAction == "dropDefault") {
                            if (table.Metadata->Kind == EKikimrTableKind::Olap && !NKikimr::AppData()->FeatureFlags.GetEnableCsDefaultValues()) {
                                ctx.AddError(TIssue(ctx.GetPosition(alterColumnList.Pos()),
                                    "Default values for column tables are disabled"));
                                return SyncError();
                            }

                            alter_columns->SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_NULL);
                        } else if (alterColumnAction == "changeCompression") {
                            if (!ParseCompressionSettings(alterColumnList, alter_columns, ctx)) {
                                return SyncError();
                            }
                        } else if (alterColumnAction == "changeEncoding") {
                            if (!ParseEncodingSettings(alterColumnList, alter_columns, ctx, table.Metadata->Kind)) {
                                return SyncError();
                            }
                        } else {
                            ctx.AddError(TIssue(ctx.GetPosition(alterColumnList.Pos()),
                                    TStringBuilder() << "Unsupported action to alter column: " << alterColumnAction));
                            return SyncError();
                        }
                    }

                    if (notNullColumns.size() > 0) {
                        if (alterTableRequest.alter_columns_size() != 0) {
                            ctx.AddError(TIssue(
                                ctx.GetPosition(listNode.Pos()),
                                "Multiple ALTER COLUMN operations of different kinds are not allowed in a single statement."
                            ));
                            return SyncError();
                        }

                        for (const auto& columnName : notNullColumns) {
                            auto* req = alterTableRequest.add_set_not_null();
                            req->set_column_name(TString(columnName));
                        }
                    }
                } else if (name == "addColumnFamilies" || name == "alterColumnFamilies") {
                    if (table.Metadata->IsOlap()) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                            "Column FAMILY is not supported for column tables"));
                        return SyncError();
                    }
                    auto listNode = action.Value().Cast<TExprList>();
                    for (size_t i = 0; i < listNode.Size(); ++i) {
                        auto item = listNode.Item(i);
                        if (auto maybeTupleList = item.Maybe<TCoNameValueTupleList>()) {
                            auto f = (name == "addColumnFamilies") ?
                                alterTableRequest.add_add_column_families() :
                                alterTableRequest.add_alter_column_families();

                            if (!ParseDataPlacementSettings(maybeTupleList.Cast(), f, "column family", ctx)) {
                                return SyncError();
                            }
                        }
                    }
                } else if (name == "addTiers" || name == "alterTiers") {
                    if (table.Metadata->IsOlap()) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                            "TIER is not supported for column tables"));
                        return SyncError();
                    }
                    auto listNode = action.Value().Cast<TExprList>();
                    for (size_t i = 0; i < listNode.Size(); ++i) {
                        auto item = listNode.Item(i);
                        if (auto maybeTupleList = item.Maybe<TCoNameValueTupleList>()) {
                            auto f = (name == "addTiers") ?
                                alterTableRequest.add_add_tiers() :
                                alterTableRequest.add_alter_tiers();

                            if (!ParseDataPlacementSettings(maybeTupleList.Cast(), f, "tier", ctx)) {
                                return SyncError();
                            }
                        }
                    }
                } else if (name == "setTableSettings") {
                    auto listNode = action.Value().Cast<TCoNameValueTupleList>();

                    for (const auto& setting : listNode) {
                        auto name = setting.Name().Value();
                        if (name == "compactionPolicy") {
                            alterTableRequest.set_set_compaction_policy(TString(
                                setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                            ));
                        } else if (IsPartitioningSetting(name)) {
                            if (!ParsePartitioningSettings(
                                *alterTableRequest.mutable_alter_partitioning_settings(), setting, ctx
                            )) {
                                return SyncError();
                            }
                        } else if (name == "keyBloomFilter") {
                            auto val = to_lower(TString(setting.Value().Cast<TCoAtom>().Value()));
                            if (val == "enabled") {
                                alterTableRequest.set_set_key_bloom_filter(Ydb::FeatureFlag::ENABLED);
                            } else if (val == "disabled") {
                                alterTableRequest.set_set_key_bloom_filter(Ydb::FeatureFlag::DISABLED);
                            } else {
                                auto errText = TStringBuilder() << "Unknown feature flag '"
                                    << val
                                    << "' for key bloom filter";
                                ctx.AddError(TIssue(ctx.GetPosition(setting.Value().Cast<TCoAtom>().Pos()),
                                    errText));
                                return SyncError();
                            }

                        } else if (name == "readReplicasSettings") {
                            if (!ParseReadReplicasSettings(*alterTableRequest.mutable_set_read_replicas_settings(), setting, ctx)) {
                                return SyncError();
                            }
                        } else if (name == "setTtlSettings") {
                            TTtlSettings ttlSettings;
                            TString error;

                            YQL_ENSURE(setting.Value().Maybe<TCoNameValueTupleList>());
                            if (!TTtlSettings::TryParse(setting.Value().Cast<TCoNameValueTupleList>(), ttlSettings, error)) {
                                ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                    TStringBuilder() << "Invalid TTL settings: " << error));
                                return SyncError();
                            }

                            ConvertTtlSettingsToProto(ttlSettings, *alterTableRequest.mutable_set_ttl_settings());
                        } else if (name == "resetTtlSettings") {
                            alterTableRequest.mutable_drop_ttl_settings();
                        } else if (name == "setMetricsLevel" || name == "resetMetricsLevel") {
                            if (!SessionCtx->Config().FeatureFlags.GetEnableDataShardDetailedMetrics()) {
                                ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                    TStringBuilder() << "METRICS_LEVEL is not supported: EnableDataShardDetailedMetrics is off"));
                                return SyncError();
                            }
                            if (name == "resetMetricsLevel") {
                                alterTableRequest.mutable_drop_metrics_settings();
                            } else {
                                auto raw = TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                                Ydb::Table::MetricsSettings::MetricsLevel level;
                                TString error;
                                if (!ParseTablesMetricsLevel(raw, level, error)) {
                                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()), error));
                                    return SyncError();
                                }
                                alterTableRequest.mutable_set_metrics_settings()->set_metrics_level(level);
                            }
                        } else {
                            ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                TStringBuilder() << "Unknown table profile setting: " << name));
                            return SyncError();
                        }
                    }
                } else if (name == "addIndex") {
                    auto listNode = action.Value().Cast<TExprList>();
                    auto add_index = alterTableRequest.add_add_indexes();
                    for (size_t i = 0; i < listNode.Size(); ++i) {
                        auto item = listNode.Item(i);
                        auto columnTuple = item.Cast<TExprList>();
                        auto nameNode = columnTuple.Item(0).Cast<TCoAtom>();
                        auto name = TString(nameNode.Value());
                        if (name == "indexName") {
                            add_index->set_name(TString(columnTuple.Item(1).Cast<TCoAtom>().Value()));
                        } else if (name == "indexType") {
                            const auto type = TString(columnTuple.Item(1).Cast<TCoAtom>().Value());
                            if (type == "syncGlobal") {
                                add_index->mutable_global_index();
                            } else if (type == "syncGlobalUnique") {
                                add_index->mutable_global_unique_index();
                            } else if (type == "asyncGlobal") {
                                add_index->mutable_global_async_index();
                            } else if (type == "globalVectorKmeansTree") {
                                add_index->mutable_global_vector_kmeans_tree_index();
                            } else if (type == "globalHnsw") {
                                if (!SessionCtx->Config().FeatureFlags.GetEnableHnswIndex()) {
                                    ctx.AddError(TIssue(ctx.GetPosition(columnTuple.Item(1).Cast<TCoAtom>().Pos()),
                                        "HNSW index support is disabled (EnableHnswIndex)"));
                                    return SyncError();
                                }
                                if (table.Metadata->StoreType == EStoreType::Column) {
                                    ctx.AddError(TIssue(ctx.GetPosition(columnTuple.Item(1).Cast<TCoAtom>().Pos()),
                                        "HNSW indexes require STORE = ROW"));
                                    return SyncError();
                                }
                                add_index->mutable_global_hnsw_index();
                            } else if (type == "globalFulltextPlain") {
                                if (!SessionCtx->Config().FeatureFlags.GetEnableFulltextIndex()) {
                                    ctx.AddError(TIssue(ctx.GetPosition(columnTuple.Item(1).Cast<TCoAtom>().Pos()),
                                        TStringBuilder() << "Fulltext index support is disabled"));
                                    return SyncError();
                                }
                                add_index->mutable_global_fulltext_plain_index();
                            } else if (type == "globalFulltextRelevance") {
                                if (!SessionCtx->Config().FeatureFlags.GetEnableFulltextIndex()) {
                                    ctx.AddError(TIssue(ctx.GetPosition(columnTuple.Item(1).Cast<TCoAtom>().Pos()),
                                        TStringBuilder() << "Fulltext index support is disabled"));
                                    return SyncError();
                                }

                                add_index->mutable_global_fulltext_relevance_index();
                            } else if (type == "globalJson") {
                                if (!SessionCtx->Config().FeatureFlags.GetEnableJsonIndex()) {
                                    ctx.AddError(TIssue(ctx.GetPosition(columnTuple.Item(1).Cast<TCoAtom>().Pos()),
                                        TStringBuilder() << "JSON index support is disabled"));
                                    return SyncError();
                                }
                                if (table.Metadata->Kind == EKikimrTableKind::Olap) {
                                    ctx.AddError(TIssue(ctx.GetPosition(columnTuple.Item(1).Cast<TCoAtom>().Pos()),
                                        "JSON index is not supported on column tables"));
                                    return SyncError();
                                }
                                add_index->mutable_global_json_index();
                            } else if (type == "localBloomFilter") {
                                if (table.Metadata->Kind != EKikimrTableKind::Datashard &&
                                    !SessionCtx->Config().FeatureFlags.GetEnableLocalBloomFilterIndex()) {
                                    ctx.AddError(TIssue(ctx.GetPosition(columnTuple.Item(1).Cast<TCoAtom>().Pos()),
                                        TStringBuilder() << "Local bloom filter index support is disabled"));
                                    return SyncError();
                                }

                                add_index->mutable_local_bloom_filter_index();
                            } else if (type == "localBloomNgramFilter") {
                                if (table.Metadata->Kind != EKikimrTableKind::Datashard &&
                                    !SessionCtx->Config().FeatureFlags.GetEnableLocalBloomNgramFilterIndex()) {
                                    ctx.AddError(TIssue(ctx.GetPosition(columnTuple.Item(1).Cast<TCoAtom>().Pos()),
                                        TStringBuilder() << "Local bloom ngram filter index support is disabled"));
                                    return SyncError();
                                }

                                add_index->mutable_local_bloom_ngram_filter_index();
                            } else if (type == "localMinMax") {
                                if (!SessionCtx->Config().FeatureFlags.GetEnableLocalMinMaxIndex()) {
                                    ctx.AddError(TIssue(ctx.GetPosition(columnTuple.Item(1).Cast<TCoAtom>().Pos()),
                                        NKikimr::NOlap::NIndexes::NMinMax::FeatureFlagDisabledErrorMessage));
                                    return SyncError();
                                }
                                add_index->mutable_local_min_max_index();
                            } else {
                                ctx.AddError(TIssue(ctx.GetPosition(columnTuple.Item(1).Cast<TCoAtom>().Pos()),
                                    TStringBuilder() << "Unknown index type: " << type));
                                return SyncError();
                            }
                        } else if (name == "indexColumns") {
                            auto columnList = columnTuple.Item(1).Cast<TCoAtomList>();
                            for (auto column : columnList) {
                                TString columnName(column.Value());
                                add_index->add_index_columns(columnName);
                            }
                        } else if (name == "dataColumns") {
                            auto columnList = columnTuple.Item(1).Cast<TCoAtomList>();
                            for (auto column : columnList) {
                                TString columnName(column.Value());
                                add_index->add_data_columns(columnName);
                            }
                        } else if (name == "flags") {
                            auto flagList = columnTuple.Item(1).Cast<TCoAtomList>();
                            for (auto flag : flagList) {
                                TString flagName(flag.Value());
                                if (flagName == "pg") {
                                    alterTableFlags |= NKqpProto::TKqpSchemeOperation::FLAG_PG_MODE;
                                } else if (flagName == "ifNotExists") {
                                    alterTableFlags |= NKqpProto::TKqpSchemeOperation::FLAG_IF_NOT_EXISTS;
                                } else {
                                    ctx.AddError(TIssue(ctx.GetPosition(nameNode.Pos()),
                                        TStringBuilder() << "Unknown add index flag: " << flagName));
                                    return SyncError();
                                }
                            }
                        } else if (name == "indexSettings") {
                            if (add_index->type_case() == Ydb::Table::TableIndex::kGlobalFulltextPlainIndex) {
                                // fulltext index has per-column analyzers settings, single value for now
                                add_index->mutable_global_fulltext_plain_index()->mutable_fulltext_settings()->add_columns()->set_column(
                                    add_index->index_columns().empty() ? "<none>" : *add_index->index_columns().rbegin()
                                );
                            } else if (add_index->type_case() == Ydb::Table::TableIndex::kGlobalFulltextRelevanceIndex) {
                                // fulltext index has per-column analyzers settings, single value for now
                                add_index->mutable_global_fulltext_relevance_index()->mutable_fulltext_settings()->add_columns()->set_column(
                                    add_index->index_columns().empty() ? "<none>" : *add_index->index_columns().rbegin()
                                );
                            }
                            auto indexSettings = columnTuple.Item(1).Cast<TCoAtomList>();
                            TIndexDescription::TLocalBloomFilterDescription localBloomFilterDesc;
                            TIndexDescription::TLocalBloomNgramFilterDescription localBloomNgramFilterDesc;
                            for (const auto& indexSetting : indexSettings.Cast<TCoNameValueTupleList>()) {
                                YQL_ENSURE(indexSetting.Value().Maybe<TCoAtom>());
                                const auto& name = to_lower(indexSetting.Name().StringValue());
                                const auto& value = indexSetting.Value().Cast<TCoAtom>();

                                TString error;

                                if (name == "parallel") {
                                    ui32 result = 0;
                                    if (TryFromString(value.StringValue(), result) && result > 0) {
                                        add_index->set_parallel(result);
                                    } else {
                                        error = TStringBuilder() << "Invalid " << name << ": " << value.StringValue();
                                    }
                                } else {
                                    switch (add_index->type_case()) {
                                        case Ydb::Table::TableIndex::kGlobalVectorKmeansTreeIndex: {
                                            NKikimr::NKMeans::FillSetting(
                                                *add_index->mutable_global_vector_kmeans_tree_index()->mutable_vector_settings(),
                                                name, value.StringValue(), error);
                                            break;
                                        }
                                        case Ydb::Table::TableIndex::kGlobalHnswIndex: {
                                            NKikimr::NKMeans::FillHnswSetting(
                                                *add_index->mutable_global_hnsw_index()->mutable_vector_settings(),
                                                name, value.StringValue(), error);
                                            break;
                                        }
                                        case Ydb::Table::TableIndex::kGlobalFulltextPlainIndex: {
                                            NKikimr::NFulltext::FillSetting(
                                                *add_index->mutable_global_fulltext_plain_index()->mutable_fulltext_settings(),
                                                name, value.StringValue(), error);
                                            break;
                                        }
                                        case Ydb::Table::TableIndex::kGlobalFulltextRelevanceIndex: {
                                            NKikimr::NFulltext::FillSetting(
                                                *add_index->mutable_global_fulltext_relevance_index()->mutable_fulltext_settings(),
                                                name, value.StringValue(), error);
                                            break;
                                        }
                                        case Ydb::Table::TableIndex::kLocalBloomFilterIndex: {
                                            FillLocalBloomFilterSetting(
                                                localBloomFilterDesc,
                                                name, value.StringValue(), error);
                                            break;
                                        }
                                        case Ydb::Table::TableIndex::kLocalBloomNgramFilterIndex: {
                                            FillLocalBloomNgramFilterSetting(
                                                localBloomNgramFilterDesc,
                                                name, value.StringValue(), error);
                                            break;
                                        }
                                        case Ydb::Table::TableIndex::kLocalMinMaxIndex: {
                                            ctx.AddError(TIssue(ctx.GetPosition(nameNode.Pos()), TStringBuilder()
                                                << "min_max index does not support setting: " << name));
                                            return SyncError();
                                        }
                                        default:
                                            ctx.AddError(TIssue(ctx.GetPosition(nameNode.Pos()), TStringBuilder()
                                                << "Unknown index setting: " << name));
                                            return SyncError();
                                    }
                                }

                                if (error) {
                                    ctx.AddError(TIssue(ctx.GetPosition(value.Pos()), error));
                                    return SyncError();
                                }
                            }

                            if (add_index->type_case() == Ydb::Table::TableIndex::kLocalBloomFilterIndex) {
                                auto* proto = add_index->mutable_local_bloom_filter_index();
                                const double fpp = localBloomFilterDesc.FalsePositiveProbability.value_or(NKikimr::NOlap::NIndexes::NDefaults::FalsePositiveProbability);
                                proto->set_false_positive_probability(fpp);
                            }

                            if (add_index->type_case() == Ydb::Table::TableIndex::kLocalBloomNgramFilterIndex) {
                                auto* proto = add_index->mutable_local_bloom_ngram_filter_index();
                                applyLocalBloomNgramFilterIndex(proto, localBloomNgramFilterDesc);
                            }
                        } else {
                            ctx.AddError(TIssue(ctx.GetPosition(nameNode.Pos()), TStringBuilder() << "Unknown index setting: " << name));
                            return SyncError();
                        }
                    }

                    if (!add_index->name()) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Pos()), "Index name should be set"));
                        return SyncError();
                    }
                    if (add_index->index_columns().empty()) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Pos()), "Index columns should be set"));
                        return SyncError();
                    }

                    switch (add_index->type_case()) {
                        case Ydb::Table::TableIndex::kGlobalIndex:
                        case Ydb::Table::TableIndex::kGlobalAsyncIndex:
                        case Ydb::Table::TableIndex::kGlobalUniqueIndex:
                        case Ydb::Table::TableIndex::kGlobalJsonIndex:
                            // no settings validation
                            break;
                        case Ydb::Table::TableIndex::kGlobalVectorKmeansTreeIndex: {
                            TString error;
                            if (!NKikimr::NKMeans::ValidateSettingsPartial(add_index->global_vector_kmeans_tree_index().vector_settings(), error)) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Pos()), error));
                                return SyncError();
                            }
                            break;
                        }
                        case Ydb::Table::TableIndex::kGlobalHnswIndex: {
                            TString error;
                            if (!NKikimr::NKMeans::ValidateHnswSettingsPartial(add_index->global_hnsw_index().vector_settings(), error)) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Pos()), error));
                                return SyncError();
                            }
                            break;
                        }
                        case Ydb::Table::TableIndex::kGlobalFulltextPlainIndex: {
                            TString error;
                            if (!NKikimr::NFulltext::ValidateSettings(add_index->global_fulltext_plain_index().fulltext_settings(), error)) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Pos()), error));
                                return SyncError();
                            }
                            break;
                        }
                        case Ydb::Table::TableIndex::kGlobalFulltextRelevanceIndex: {
                            TString error;
                            if (!NKikimr::NFulltext::ValidateSettings(add_index->global_fulltext_relevance_index().fulltext_settings(), error)) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Pos()), error));
                                return SyncError();
                            }
                            break;
                        }
                        case Ydb::Table::TableIndex::kLocalBloomFilterIndex:
                            if (!add_index->data_columns().empty()) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                                    "Local bloom index does not support data columns"));
                                return SyncError();
                            }
                            if (table.Metadata->StoreType == EStoreType::Column) {
                                if (add_index->index_columns().size() != 1) {
                                    ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                                        "Local bloom index on column tables requires exactly one index column"));
                                    return SyncError();
                                }
                            } else {
                                // Row-store: columns must be a left-prefix of the primary key.
                                const auto& pk = table.Metadata->KeyColumnNames;
                                const auto& idxCols = add_index->index_columns();
                                bool validPrefix = static_cast<size_t>(idxCols.size()) <= pk.size();
                                for (size_t i = 0; validPrefix && i < static_cast<size_t>(idxCols.size()); ++i) {
                                    validPrefix = (idxCols[i] == pk[i]);
                                }
                                if (!validPrefix) {
                                    ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                                        "Bloom filter index columns must be a prefix of the primary key"));
                                    return SyncError();
                                }
                            }
                            break;
                        case Ydb::Table::TableIndex::kLocalBloomNgramFilterIndex:
                            if (table.Metadata->StoreType != EStoreType::Column) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Pos()), "Local bloom ngram indexes are supported only for column tables"));
                                return SyncError();
                            }

                            break;
                        case Ydb::Table::TableIndex::kLocalMinMaxIndex: {
                            if (table.Metadata->StoreType != EStoreType::Column) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                                 NKikimr::NOlap::NIndexes::NMinMax::DisabledForRowTablesErrorMessage));
                                return SyncError();
                            }

                            if (!add_index->data_columns().empty()) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                                    NKikimr::NOlap::NIndexes::NMinMax::IncorrectDataColumnsErrorMessage(add_index->data_columns())));
                                return SyncError();
                            }

                            if (add_index->index_columns_size() != 1) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                                    NKikimr::NOlap::NIndexes::NMinMax::IncorrectIndexColumnsErrorMessage(add_index->index_columns())));
                                return SyncError();
                            }

                            break;
                        }
                        case Ydb::Table::TableIndex::TYPE_NOT_SET: {
                            ctx.AddError(TIssue(ctx.GetPosition(action.Pos()), "Index type should be set"));
                            return SyncError();
                        }
                    }
                } else if (name == "alterIndex") {
                    if (maybeAlter.Cast().Actions().Size() > 1) {
                        ctx.AddError(
                            TIssue(ctx.GetPosition(action.Name().Pos()),
                                   "ALTER INDEX action cannot be combined with any other ALTER TABLE action"
                            )
                        );
                        return SyncError();
                    }
                    auto listNode = action.Value().Cast<TCoNameValueTupleList>();
                    TString alterIndexName;
                    TMaybeNode<TExprBase> alterIndexTableSettingsExpr;
                    TMaybeNode<TExprBase> alterIndexIndexSettingsExpr;
                    for (auto&& indexSetting : listNode) {
                        const auto settingName = indexSetting.Name().Value();
                        if (settingName == "indexName") {
                            alterIndexName = indexSetting.Value().Cast<TCoAtom>().StringValue();
                        } else if (settingName == "tableSettings") {
                            alterIndexTableSettingsExpr = indexSetting.Value();
                        } else if (settingName == "indexSettings") {
                            alterIndexIndexSettingsExpr = indexSetting.Value();
                        } else {
                            ctx.AddError(
                                TIssue(ctx.GetPosition(indexSetting.Name().Pos()),
                                       TStringBuilder() << "Unknown alter index setting: " << settingName
                                )
                            );

                            return SyncError();
                        }
                    }

                    if (alterIndexName.empty()) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()), "Index name is not set for ALTER INDEX"));
                        return SyncError();
                    }

                    const auto tableSettingsCount = alterIndexTableSettingsExpr
                        ? alterIndexTableSettingsExpr.Cast<TCoNameValueTupleList>().Size()
                        : 0;
                    const auto indexSettingsCount = alterIndexIndexSettingsExpr
                        ? alterIndexIndexSettingsExpr.Cast<TCoNameValueTupleList>().Size()
                        : 0;

                    if (table.Metadata->StoreType == EStoreType::Column) {
                        const auto indexIter = std::find_if(table.Metadata->Indexes.begin(), table.Metadata->Indexes.end(), [&alterIndexName] (const auto& index) {
                            return index.Name == alterIndexName;
                        });
                        if (indexIter == table.Metadata->Indexes.end()) {
                            if (table.Metadata->Indexes.empty()) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                                    TStringBuilder() << table.Metadata->Name << " has no indexes, so index " << alterIndexName << " does not exist in " << table.Metadata->Name << "."));
                                return SyncError();
                            }

                            TStringBuilder allIndexes;
                            allIndexes << "[";
                            bool firstIndex = true;
                            for (auto& index: table.Metadata->Indexes) {
                                if (!firstIndex) allIndexes << ", ";
                                allIndexes << index.Name;
                                firstIndex = false;
                            }
                            allIndexes << "]";
                            ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                                TStringBuilder() << "Index " << alterIndexName << " does not exist in table " << table.Metadata->Name << ". Only these " << table.Metadata->Indexes.size() << " do exist: " << allIndexes));
                            return SyncError();
                        }

                        if (indexIter->Type != NYql::TIndexDescription::EType::LocalBloomFilter && indexIter->Type != NYql::TIndexDescription::EType::LocalBloomNgramFilter ) {
                            YQL_ENSURE(indexIter->Type ==  NYql::TIndexDescription::EType::LocalMinMax);
                            ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                                TStringBuilder() << "Index " << alterIndexName << " is MIN_MAX index. "
                                "Only BLOOM_FILTER and BLOOM_NGRAMM_FILTER indexes can be used in ALTER INDEX statement in Column Shards"));
                            return SyncError();
                        }
                        if (tableSettingsCount > 0) {
                            ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                                "ALTER INDEX option 'tableSettings' is not supported for column tables; use 'indexSettings'"));
                            return SyncError();
                        }

                        if (indexSettingsCount == 0) {
                            ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                                "ALTER INDEX for column tables requires non-empty option 'indexSettings'"));
                            return SyncError();
                        }

                        auto add_index = alterTableRequest.add_add_indexes();
                        add_index->set_name(alterIndexName);
                        add_index->add_index_columns(indexIter->KeyColumns[0]);
                        const auto alterIndexSettings = alterIndexIndexSettingsExpr.Cast<TCoNameValueTupleList>();

                        if (indexIter->Type == NYql::TIndexDescription::EType::LocalBloomFilter) {
                            if (table.Metadata->Kind != EKikimrTableKind::Datashard &&
                                !SessionCtx->Config().FeatureFlags.GetEnableLocalBloomFilterIndex()) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                                    "Local bloom filter index support is disabled"));
                                return SyncError();
                            }

                            TIndexDescription::TLocalBloomFilterDescription localBloomFilterDesc;
                            for (auto&& is : alterIndexSettings) {
                                YQL_ENSURE(is.Value().Maybe<TCoAtom>());
                                const auto& nameAtom = is.Name();
                                const auto& valueAtom = is.Value().Cast<TCoAtom>();

                                TString bloomErr;
                                FillLocalBloomFilterSetting(localBloomFilterDesc, nameAtom.StringValue(), valueAtom.StringValue(), bloomErr);
                                if (bloomErr) {
                                    ctx.AddError(TIssue(ctx.GetPosition(valueAtom.Pos()), bloomErr));
                                    return SyncError();
                                }
                            }
                            auto* proto = add_index->mutable_local_bloom_filter_index();
                            if (localBloomFilterDesc.FalsePositiveProbability) {
                                proto->set_false_positive_probability(*localBloomFilterDesc.FalsePositiveProbability);
                            }

                        } else {
                            if (table.Metadata->Kind != EKikimrTableKind::Datashard &&
                                !SessionCtx->Config().FeatureFlags.GetEnableLocalBloomNgramFilterIndex()) {
                                ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                                    "Local bloom ngram filter index support is disabled"));
                                return SyncError();
                            }
                            TIndexDescription::TLocalBloomNgramFilterDescription localBloomNgramFilterDesc;
                            for (auto&& is : alterIndexSettings) {
                                YQL_ENSURE(is.Value().Maybe<TCoAtom>());
                                const auto& nameAtom = is.Name();
                                const auto& valueAtom = is.Value().Cast<TCoAtom>();

                                TString ngramErr;
                                FillLocalBloomNgramFilterSetting(localBloomNgramFilterDesc, nameAtom.StringValue(), valueAtom.StringValue(), ngramErr);
                                if (ngramErr) {
                                    ctx.AddError(TIssue(ctx.GetPosition(valueAtom.Pos()), ngramErr));
                                    return SyncError();
                                }
                            }
                            auto* proto = add_index->mutable_local_bloom_ngram_filter_index();
                            applyLocalBloomNgramFilterIndex(proto, localBloomNgramFilterDesc);
                        }
                    } else {
                        const auto indexIter = std::find_if(table.Metadata->Indexes.begin(), table.Metadata->Indexes.end(), [&alterIndexName] (const auto& index) {
                            return index.Name == alterIndexName;
                        });

                        if (indexIter == table.Metadata->Indexes.end()) {
                            ctx.AddError(
                                YqlIssue(ctx.GetPosition(action.Name().Pos()),
                                    TIssuesIds::KIKIMR_SCHEME_ERROR,
                                    TStringBuilder() << "Unknown index name: " << alterIndexName));
                            return SyncError();
                        }

                        auto indexTablePaths = NKikimr::NKqp::NSchemeHelpers::CreateIndexTablePath(table.Metadata->Name, *indexIter);
                        if (indexTablePaths.size() != 1) {
                            ctx.AddError(
                                TIssue(ctx.GetPosition(action.Name().Pos()),
                                    TStringBuilder() << "Only index with one impl table is supported"));
                            return SyncError();
                        }

                        alterTableRequest.set_path(std::move(indexTablePaths[0]));
                        if (indexSettingsCount > 0) {
                            ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                                "ALTER INDEX option 'indexSettings' is not supported for row tables; use 'tableSettings'"));
                            return SyncError();
                        }

                        if (alterIndexTableSettingsExpr) {
                            for (auto&& tableSetting : alterIndexTableSettingsExpr.Cast<TCoNameValueTupleList>()) {
                                const auto tsName = tableSetting.Name().Value();
                                if (IsPartitioningSetting(tsName)) {
                                    if (!ParsePartitioningSettings(
                                        *alterTableRequest.mutable_alter_partitioning_settings(), tableSetting, ctx
                                    )) {
                                        return SyncError();
                                    }
                                } else if (tsName == "readReplicasSettings") {
                                    if (!ParseReadReplicasSettings(*alterTableRequest.mutable_set_read_replicas_settings(), tableSetting, ctx)) {
                                        return SyncError();
                                    }
                                } else {
                                    ctx.AddError(
                                        TIssue(ctx.GetPosition(tableSetting.Name().Pos()),
                                               TStringBuilder() << "Unknown index table setting: " << tsName
                                        )
                                    );
                                    return SyncError();
                                }
                            }
                        }
                    }
                } else if (name == "dropIndex") {
                    auto nameNode = action.Value().Cast<TCoAtom>();
                    alterTableRequest.add_drop_indexes(TString(nameNode.Value()));
                } else if (name == "addStatistics") {
                    if (!SessionCtx->Config().FeatureFlags.GetEnableColumnStatistics()) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                            "Multi-column statistics support is disabled"));
                        return SyncError();
                    }
                    auto listNode = action.Value().Cast<TExprList>();
                    auto add_statistics = alterTableRequest.add_add_statistics();
                    for (size_t i = 0; i < listNode.Size(); ++i) {
                        auto columnTuple = listNode.Item(i).Cast<TExprList>();
                        auto nameNode = columnTuple.Item(0).Cast<TCoAtom>();
                        auto itemName = TString(nameNode.Value());
                        if (itemName == "statisticsName") {
                            add_statistics->set_name(TString(columnTuple.Item(1).Cast<TCoAtom>().Value()));
                        } else if (itemName == "statisticsColumns") {
                            auto columnList = columnTuple.Item(1).Cast<TCoAtomList>();
                            for (auto column : columnList) {
                                add_statistics->add_columns(TString(column.Value()));
                            }
                        } else if (itemName == "statisticsTypes") {
                            auto typeList = columnTuple.Item(1).Cast<TCoAtomList>();
                            for (auto type : typeList) {
                                const auto typeName = to_upper(TString(type.Value()));
                                if (typeName == "COUNT_MIN_SKETCH") {
                                    add_statistics->add_types(Ydb::Table::TableMultiColumnStatistics::COUNT_MIN_SKETCH);
                                } else if (typeName == "EQ_HEIGHT_HISTOGRAM") {
                                    add_statistics->add_types(Ydb::Table::TableMultiColumnStatistics::EQ_HEIGHT_HISTOGRAM);
                                } else {
                                    ctx.AddError(TIssue(ctx.GetPosition(type.Pos()),
                                        TStringBuilder() << "Unknown statistic type: " << TString(type.Value())));
                                    return SyncError();
                                }
                            }
                        } else {
                            ctx.AddError(TIssue(ctx.GetPosition(nameNode.Pos()),
                                TStringBuilder() << "Unknown add statistics item: " << itemName));
                            return SyncError();
                        }
                    }
                } else if (name == "dropStatistics") {
                    if (!SessionCtx->Config().FeatureFlags.GetEnableColumnStatistics()) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                            "Multi-column statistics support is disabled"));
                        return SyncError();
                    }
                    auto nameNode = action.Value().Cast<TCoAtom>();
                    alterTableRequest.add_drop_statistics(TString(nameNode.Value()));
                } else if (name == "addChangefeed") {
                    auto listNode = action.Value().Cast<TExprList>();
                    auto add_changefeed = alterTableRequest.add_add_changefeeds();
                    for (size_t i = 0; i < listNode.Size(); ++i) {
                        auto item = listNode.Item(i);
                        auto columnTuple = item.Cast<TExprList>();
                        auto nameNode = columnTuple.Item(0).Cast<TCoAtom>();
                        auto name = TString(nameNode.Value());
                        if (name == "name") {
                            add_changefeed->set_name(TString(columnTuple.Item(1).Cast<TCoAtom>().Value()));
                        } else if (name == "settings") {
                            for (const auto& setting : columnTuple.Item(1).Cast<TCoNameValueTupleList>()) {
                                auto name = setting.Name().Value();
                                if (name == "mode") {
                                    auto mode = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );

                                    if (to_lower(mode) == "keys_only") {
                                        add_changefeed->set_mode(Ydb::Table::ChangefeedMode::MODE_KEYS_ONLY);
                                    } else if (to_lower(mode) == "updates") {
                                        add_changefeed->set_mode(Ydb::Table::ChangefeedMode::MODE_UPDATES);
                                    } else if (to_lower(mode) == "new_image") {
                                        add_changefeed->set_mode(Ydb::Table::ChangefeedMode::MODE_NEW_IMAGE);
                                    } else if (to_lower(mode) == "old_image") {
                                        add_changefeed->set_mode(Ydb::Table::ChangefeedMode::MODE_OLD_IMAGE);
                                    } else if (to_lower(mode) == "new_and_old_images") {
                                        add_changefeed->set_mode(Ydb::Table::ChangefeedMode::MODE_NEW_AND_OLD_IMAGES);
                                    } else {
                                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                            TStringBuilder() << "Unknown changefeed mode: " << mode));
                                        return SyncError();
                                    }
                                } else if (name == "format") {
                                    auto format = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );

                                    if (to_lower(format) == "json") {
                                        add_changefeed->set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
                                    } else if (to_lower(format) == "dynamodb_streams_json") {
                                        add_changefeed->set_format(Ydb::Table::ChangefeedFormat::FORMAT_DYNAMODB_STREAMS_JSON);
                                    } else if (to_lower(format) == "debezium_json") {
                                        add_changefeed->set_format(Ydb::Table::ChangefeedFormat::FORMAT_DEBEZIUM_JSON);
                                    } else {
                                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                            TStringBuilder() << "Unknown changefeed format: " << format));
                                        return SyncError();
                                    }
                                } else if (name == "compression") {
                                    auto compression = to_lower(TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    ));

                                    if (compression == "none") {
                                        add_changefeed->mutable_compression()->mutable_none();
                                    } else if (compression == "zstd") {
                                        add_changefeed->mutable_compression()->mutable_zstd();
                                    } else {
                                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                            TStringBuilder() << "Unknown changefeed compression codec: " << compression));
                                        return SyncError();
                                    }
                                } else if (name == "compression_level") {
                                    if (!add_changefeed->has_compression()
                                            || !add_changefeed->compression().has_zstd()) {
                                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                            "Changefeed compression level requires ZSTD compression"));
                                        return SyncError();
                                    }

                                    auto value = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );
                                    i32 level;
                                    if (!TryFromString(value, level)) {
                                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                            "Changefeed compression level must be a 32-bit integer"));
                                        return SyncError();
                                    }
                                    add_changefeed->mutable_compression()->mutable_zstd()->set_level(level);
                                } else if (name == "initial_scan") {
                                    auto value = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );

                                    add_changefeed->set_initial_scan(FromString<bool>(to_lower(value)));
                                } else if (name == "user_sids") {
                                    auto value = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );

                                    add_changefeed->set_user_sids(FromString<bool>(to_lower(value)));
                                } else if (name == "trace_ids") {
                                    auto value = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );

                                    add_changefeed->set_trace_ids(FromString<bool>(to_lower(value)));
                                } else if (name == "virtual_timestamps") {
                                    auto value = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );

                                    add_changefeed->set_virtual_timestamps(FromString<bool>(to_lower(value)));
                                } else if (name == "barriers_interval" || name == "resolved_timestamps") {
                                    YQL_ENSURE(setting.Value().Maybe<TCoInterval>());
                                    const auto value = FromString<i64>(
                                        setting.Value().Cast<TCoInterval>().Literal().Value()
                                    );

                                    if (value < static_cast<i64>(TDuration::Seconds(1).MicroSeconds())) {
                                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                            TStringBuilder() << name << " must be at least 1 second"));
                                        return SyncError();
                                    }

                                    const auto interval = TDuration::FromValue(value);
                                    auto& resolvedTimestamps = *add_changefeed->mutable_resolved_timestamps_interval();
                                    resolvedTimestamps.set_seconds(interval.Seconds());
                                } else if (name == "schema_changes") {
                                    auto value = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );

                                    add_changefeed->set_schema_changes(FromString<bool>(to_lower(value)));
                                } else if (name == "retention_period") {
                                    YQL_ENSURE(setting.Value().Maybe<TCoInterval>());
                                    const auto value = FromString<i64>(
                                        setting.Value().Cast<TCoInterval>().Literal().Value()
                                    );

                                    if (value <= 0) {
                                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                            TStringBuilder() << name << " must be positive"));
                                        return SyncError();
                                    }

                                    const auto duration = TDuration::FromValue(value);
                                    auto& retention = *add_changefeed->mutable_retention_period();
                                    retention.set_seconds(duration.Seconds());
                                } else if (name == "topic_auto_partitioning") {
                                    auto* settings = add_changefeed->mutable_topic_partitioning_settings()->mutable_auto_partitioning_settings();

                                    auto val = to_lower(TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    ));
                                    if (val == "enabled") {
                                        settings->set_strategy(::Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_SCALE_UP_AND_DOWN);
                                    } else if (val == "disabled") {
                                        settings->set_strategy(::Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_DISABLED);
                                    } else {
                                        ctx.AddError(
                                            TIssue(ctx.GetPosition(setting.Name().Pos()),
                                                TStringBuilder() << "Unknown changefeed topic autopartitioning '" << val << "'"
                                            )
                                        );
                                        return SyncError();
                                    }
                                } else if (name == "topic_max_active_partitions") {
                                    auto value = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );

                                    i64 maxActivePartitions;
                                    if (!TryFromString(value, maxActivePartitions) || maxActivePartitions <= 0) {
                                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                            TStringBuilder() << name << " must be greater than 0"));
                                        return SyncError();
                                    }

                                    add_changefeed->mutable_topic_partitioning_settings()->set_max_active_partitions(maxActivePartitions);
                                } else if (name == "topic_min_active_partitions") {
                                    auto value = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );

                                    i64 minActivePartitions;
                                    if (!TryFromString(value, minActivePartitions) || minActivePartitions <= 0) {
                                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                            TStringBuilder() << name << " must be greater than 0"));
                                        return SyncError();
                                    }

                                    add_changefeed->mutable_topic_partitioning_settings()->set_min_active_partitions(minActivePartitions);
                                } else if (name == "aws_region") {
                                    auto value = TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );

                                    add_changefeed->set_aws_region(value);
                                } else if (name == "local") {
                                    // nop
                                } else {
                                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                        TStringBuilder() << "Unknown changefeed setting: " << name));
                                    return SyncError();
                                }
                            }
                        } else if (name == "state") {
                            YQL_ENSURE(!columnTuple.Item(1).Maybe<TCoAtom>());
                        } else {
                            ctx.AddError(TIssue(ctx.GetPosition(nameNode.Pos()),
                                TStringBuilder() << "Unknown add changefeed setting: " << name));
                            return SyncError();
                        }
                    }
                } else if (name == "dropChangefeed") {
                    auto nameNode = action.Value().Cast<TCoAtom>();
                    alterTableRequest.add_drop_changefeeds(TString(nameNode.Value()));
                } else if (name == "renameIndexTo") {
                    auto listNode = action.Value().Cast<TExprList>();
                    auto renameIndexes = alterTableRequest.add_rename_indexes();
                    for (size_t i = 0; i < listNode.Size(); ++i) {
                        auto item = listNode.Item(i);
                        auto columnTuple = item.Cast<TExprList>();
                        auto nameNode = columnTuple.Item(0).Cast<TCoAtom>();
                        auto name = TString(nameNode.Value());
                        if (name == "src") {
                            renameIndexes->set_source_name(columnTuple.Item(1).Cast<TCoAtom>().StringValue());
                        } else if (name == "dst") {
                            renameIndexes->set_destination_name(columnTuple.Item(1).Cast<TCoAtom>().StringValue());
                        } else {
                            ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                                TStringBuilder() << "Unknown renameIndexTo param: " << name));
                            return SyncError();
                        }
                    }
                } else if (name == "rebuildIndex") {
                    auto listNode = action.Value().Cast<TExprList>();
                    auto add_index = alterTableRequest.add_add_indexes();
                    TString rebuildIndexName;
                    bool hasUserColumns = false;

                    // Parse the same way as addIndex
                    for (size_t i = 0; i < listNode.Size(); ++i) {
                        auto item = listNode.Item(i);
                        auto columnTuple = item.Cast<TExprList>();
                        auto nameNode = columnTuple.Item(0).Cast<TCoAtom>();
                        auto n = TString(nameNode.Value());
                        if (n == "indexName") {
                            rebuildIndexName = TString(columnTuple.Item(1).Cast<TCoAtom>().Value());
                            add_index->set_name(rebuildIndexName);
                        } else if (n == "indexType") {
                            // Will be resolved from existing index below
                        } else if (n == "indexColumns") {
                            auto columnList = columnTuple.Item(1).Cast<TCoAtomList>();
                            for (auto column : columnList) {
                                add_index->add_index_columns(TString(column.Value()));
                            }
                            hasUserColumns = columnList.Size() > 0;
                        } else if (n == "dataColumns") {
                            auto columnList = columnTuple.Item(1).Cast<TCoAtomList>();
                            for (auto column : columnList) {
                                add_index->add_data_columns(TString(column.Value()));
                            }
                        } else if (n == "indexSettings") {
                            // Defer settings parsing until after we resolve the index type
                        }
                    }

                    // Find existing index in table metadata
                    const NYql::TIndexDescription* existingIndex = nullptr;
                    for (const auto& idx : table.Metadata->Indexes) {
                        if (idx.Name == rebuildIndexName) {
                            existingIndex = &idx;
                            break;
                        }
                    }

                    if (!existingIndex) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                            TStringBuilder() << "Index '" << rebuildIndexName << "' not found"));
                        return SyncError();
                    }

                    if (!NYql::TIndexDescription::IsVectorIndex(existingIndex->Type)) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                            TStringBuilder() << "REBUILD INDEX is only supported for vector indexes"));
                        return SyncError();
                    }

                    Ydb::Table::GlobalVectorKMeansTreeIndex* vectorIndex = nullptr;
                    if (existingIndex->Type == NYql::TIndexDescription::EType::GlobalSyncHnsw) {
                        if (!SessionCtx->Config().FeatureFlags.GetEnableHnswIndex()) {
                            ctx.AddError(TIssue(ctx.GetPosition(action.Pos()),
                                "HNSW index support is disabled (EnableHnswIndex)"));
                            return SyncError();
                        }
                        vectorIndex = add_index->mutable_global_hnsw_index();
                    } else {
                        vectorIndex = add_index->mutable_global_vector_kmeans_tree_index();
                    }

                    // If user didn't provide ON columns, inherit from existing index
                    if (!hasUserColumns) {
                        for (const auto& col : existingIndex->KeyColumns) {
                            add_index->add_index_columns(col);
                        }
                    }
                    // Inherit data columns if user didn't provide any
                    if (add_index->data_columns().empty()) {
                        for (const auto& col : existingIndex->DataColumns) {
                            add_index->add_data_columns(col);
                        }
                    }

                    // Parse user-provided index settings (don't pre-populate with existing;
                    // schemeshard will merge with existing settings in Prepare)
                    auto* vectorSettings = vectorIndex->mutable_vector_settings();
                    for (size_t i = 0; i < listNode.Size(); ++i) {
                        auto item = listNode.Item(i);
                        auto columnTuple = item.Cast<TExprList>();
                        auto nameNode = columnTuple.Item(0).Cast<TCoAtom>();
                        auto n = TString(nameNode.Value());
                        if (n == "indexSettings") {
                            auto indexSettings = columnTuple.Item(1).Cast<TCoAtomList>();
                            for (const auto& indexSetting : indexSettings.Cast<TCoNameValueTupleList>()) {
                                YQL_ENSURE(indexSetting.Value().Maybe<TCoAtom>());
                                const auto& settingName = to_lower(indexSetting.Name().StringValue());
                                const auto& value = indexSetting.Value().Cast<TCoAtom>();

                                if (settingName == "distance" || settingName == "similarity"
                                    || settingName == "vector_type" || settingName == "vector_dimension")
                                {
                                    ctx.AddError(TIssue(ctx.GetPosition(value.Pos()),
                                        "Can't override parameters distance, similarity, vector_type or vector_dimension on index rebuild"));
                                    return SyncError();
                                }

                                TString error;
                                if (settingName == "parallel") {
                                    ui32 result = 0;
                                    if (TryFromString(value.StringValue(), result) && result > 0) {
                                        add_index->set_parallel(result);
                                    } else {
                                        error = TStringBuilder() << "Invalid " << settingName << ": " << value.StringValue();
                                    }
                                } else {
                                    const auto fillSetting = add_index->type_case() == Ydb::Table::TableIndex::kGlobalHnswIndex
                                        ? NKikimr::NKMeans::FillHnswSetting : NKikimr::NKMeans::FillSetting;
                                    fillSetting(*vectorSettings, settingName, value.StringValue(), error);
                                }
                                if (error) {
                                    ctx.AddError(TIssue(ctx.GetPosition(value.Pos()), error));
                                    return SyncError();
                                }
                            }
                        }
                    }

                    // NB: don't run ValidateSettingsPartial here. On rebuild the nested
                    // VectorIndexSettings (metric/vector_type/vector_dimension) is inherited
                    // from the existing index and cannot be provided by the user, so it is
                    // always empty at this point and the check would spuriously fail with
                    // "vector index settings should be set". levels/clusters are already
                    // bounds-checked in FillSetting, and full validation runs on the
                    // schemeshard side after merging with the existing index settings.

                    // Mark as rebuild via flags
                    alterTableFlags |= NKqpProto::TKqpSchemeOperation::FLAG_REBUILD_INDEX;

                } else if (name == "compact") {
                    if (table.Metadata->StoreType == EStoreType::Row && !SessionCtx->Config().FeatureFlags.GetEnableForcedCompactions()) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                            TStringBuilder() << "Compact is not allowed for row tables"));
                        return SyncError();
                    }
                    if (table.Metadata->StoreType == EStoreType::Column && !SessionCtx->Config().FeatureFlags.GetEnableForcedColumnCompactions()) {
                        ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                            TStringBuilder() << "Compact is not allowed for column tables"));
                        return SyncError();
                    }
                    auto& compact = *alterTableRequest.mutable_compact();
                    const auto& listNode = action.Value().Cast<TCoNameValueTupleList>();
                     for (const auto& compactParam : listNode) {
                        const auto& paramName = compactParam.Name().Value();
                        if (paramName == "settings") {
                            const auto& settingsList = compactParam.Value().Cast<TCoNameValueTupleList>();
                            for (const auto& setting : settingsList) {
                                const auto& name = setting.Name().Value();
                                if (name == "cascade") {
                                    auto value = FromString<bool>(to_lower(TString(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    )));

                                    compact.set_cascade(value);
                                } else if (name == "parallel") {
                                    i32 value = FromString<i32>(
                                        setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value()
                                    );
                                    if (value <= 0) {
                                        ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                                            TStringBuilder() << name << " must be positive"));
                                        return SyncError();
                                    }

                                    compact.set_max_shards_in_flight(value);
                                }
                            }
                        }
                     }
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(action.Name().Pos()),
                        TStringBuilder() << "Unknown alter table action: " << name));
                    return SyncError();
                }
            }

            NThreading::TFuture<IKikimrGateway::TGenericResult> future;
            bool isTableStore = (table.Metadata->TableType == ETableType::TableStore);  // Doesn't set, so always false
            bool isColumn = (table.Metadata->StoreType == EStoreType::Column);

            if (isTableStore) {
                YDB_LOG_VERIFY(false);
                if (!isColumn) {
                    ctx.AddError(TIssue(ctx.GetPosition(input->Pos()),
                        TStringBuilder() << "TABLESTORE with not COLUMN store"));
                    return SyncError();
                }
                future = Gateway->AlterTableStore(cluster, ParseAlterTableStoreSettings(maybeAlter.Cast()));
            } else if (isColumn && !hasGeneratedColumns) {
                future = Gateway->AlterColumnTable(cluster, std::move(alterTableRequest));
            } else {
                TMaybe<TString> requestType;
                if (!SessionCtx->Query().DocumentApiRestricted) {
                    requestType = NKikimr::NDocApi::RequestType;
                }

                if (hasGeneratedColumns && indexBuildSettings.has_column_build_operation()) {
                    ctx.AddError(TIssue(ctx.GetPosition(input->Pos()),
                        "Adding VIRTUAL GENERATED columns together with columns requiring a build is not supported"));
                    return SyncError();
                }

                future = Gateway->AlterTable(cluster, std::move(alterTableRequest), requestType, alterTableFlags, std::move(indexBuildSettings));
            }

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                    Y_UNUSED(res);
                    auto resultNode = ctx.NewWorld(input->Pos());
                    return resultNode;
                });
        }

        if (auto maybeCreateSequence = TMaybeNode<TKiCreateSequence>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeCreateSequence.Cast().DataSink().Cluster());
            TCreateSequenceSettings createSequenceSettings = ParseCreateSequenceSettings(maybeCreateSequence.Cast());
            bool existingOk = (maybeCreateSequence.ExistingOk().Cast().Value() == "1");

            auto future = Gateway->CreateSequence(cluster, createSequenceSettings, existingOk);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing CREATE SEQUENCE");
        }

        if (auto maybeDropSequence = TMaybeNode<TKiDropSequence>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeDropSequence.Cast().DataSink().Cluster());
            TDropSequenceSettings dropSequenceSettings = ParseDropSequenceSettings(maybeDropSequence.Cast());

            bool missingOk = (maybeDropSequence.MissingOk().Cast().Value() == "1");

            auto future = Gateway->DropSequence(cluster, dropSequenceSettings, missingOk);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing DROP SEQUENCE");
        }

        if (auto maybeAlterSequence = TMaybeNode<TKiAlterSequence>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeAlterSequence.Cast().DataSink().Cluster());
            TAlterSequenceSettings alterSequenceSettings = ParseAlterSequenceSettings(maybeAlterSequence.Cast());
            bool missingOk = (maybeAlterSequence.MissingOk().Cast().Value() == "1");

            auto future = Gateway->AlterSequence(cluster, alterSequenceSettings, missingOk);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing CREATE SEQUENCE");
        }

        if (auto maybeCreate = TMaybeNode<TKiCreateTopic>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }
            auto cluster = TString(maybeCreate.Cast().DataSink().Cluster());
            TString topicName = TString(maybeCreate.Cast().Topic());
            Ydb::Topic::CreateTopicRequest createReq;
            createReq.set_path(topicName);
            for (const auto& consumer : maybeCreate.Cast().Consumers()) {
                auto error = AddConsumerToTopicRequest(createReq.add_consumers(), consumer);
                if (!error.empty()) {
                    ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), TStringBuilder() << error));
                    return SyncError();
                }
            }
            AddTopicSettingsToRequest(&createReq,maybeCreate.Cast().TopicSettings());
            bool existingOk = (maybeCreate.ExistingOk().Cast().Value() == "1");

            auto future = Gateway->CreateTopic(cluster, std::move(createReq), existingOk);

            return WrapFuture(future,
                              [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                                  Y_UNUSED(res);
                                  auto resultNode = ctx.NewWorld(input->Pos());
                                  return resultNode;
                              }, "Executing CREATE TOPIC");
        }

        if (auto maybeAlter = TMaybeNode<TKiAlterTopic>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }
            auto cluster = TString(maybeAlter.Cast().DataSink().Cluster());
            TString topicName = TString(maybeAlter.Cast().Topic());
            Ydb::Topic::AlterTopicRequest alterReq;
            alterReq.set_path(topicName);
            for (const auto& consumer : maybeAlter.Cast().AddConsumers()) {
                auto error = AddConsumerToTopicRequest(alterReq.add_add_consumers(), consumer);
                if (!error.empty()) {
                    ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), TStringBuilder() << error << input->Content()));
                    return SyncError();
                }
            }
            for (const auto& consumer : maybeAlter.Cast().AlterConsumers()) {
                auto error = AddAlterConsumerToTopicRequest(alterReq.add_alter_consumers(), consumer);
                if (!error.empty()) {
                    ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), TStringBuilder() << error << input->Content()));
                    return SyncError();
                }
            }
            for (const auto& consumer : maybeAlter.Cast().DropConsumers()) {
                auto name = consumer.Cast<TCoAtom>().StringValue();
                alterReq.add_drop_consumers(name);
            }
            bool missingOk = (maybeAlter.MissingOk().Cast().Value() == "1");
            AddAlterTopicSettingsToRequest(&alterReq, maybeAlter.Cast().TopicSettings());
            auto future = Gateway->AlterTopic(cluster, std::move(alterReq), missingOk);

            return WrapFuture(future,
                              [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                                  Y_UNUSED(res);
                                  auto resultNode = ctx.NewWorld(input->Pos());
                                  return resultNode;
                              }, "Executing ALTER TOPIC");
        }

        if (auto maybeDrop = TMaybeNode<TKiDropTopic>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }
            auto cluster = TString(maybeDrop.Cast().DataSink().Cluster());
            TString topicName = TString(maybeDrop.Cast().Topic());
            bool missingOk = (maybeDrop.MissingOk().Cast().Value() == "1");

            auto future = Gateway->DropTopic(cluster, topicName, missingOk);

            return WrapFuture(future,
                              [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                                  Y_UNUSED(res);
                                  auto resultNode = ctx.NewWorld(input->Pos());
                                  return resultNode;
                              }, "Executing DROP TOPIC");
        }

        if (auto maybeCreateReplication = TMaybeNode<TKiCreateReplication>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto createReplication = maybeCreateReplication.Cast();

            TCreateReplicationSettings settings;
            settings.Name = TString(createReplication.Replication());

            for (auto target : createReplication.Targets()) {
                settings.Targets.emplace_back(
                    target.RemotePath().Cast<TCoAtom>().StringValue(),
                    target.LocalPath().Cast<TCoAtom>().StringValue()
                );
            }

            if (!ParseAsyncReplicationSettings(
                settings.Settings,
                createReplication.ReplicationSettings(),
                ctx,
                createReplication.Pos(),
                SessionCtx->Config().FeatureFlags.GetDisableOldSecretCreation())
            ) {
                return SyncError();
            }

            if (!settings.Settings.ConnectionString && (!settings.Settings.Endpoint || !settings.Settings.Database)) {
                ctx.AddError(TIssue(ctx.GetPosition(createReplication.Pos()),
                    "Neither CONNECTION_STRING nor ENDPOINT/DATABASE are provided"));
                return SyncError();
            }

            if (const auto& x = settings.Settings.StaticCredentials; x && !x->UserName) {
                ctx.AddError(TIssue(ctx.GetPosition(createReplication.Pos()),
                    "USER is not provided"));
                return SyncError();
            }

            if (const auto& x = settings.Settings.StaticCredentials; x && !x->Password && !x->PasswordSecretName) {
                ctx.AddError(TIssue(ctx.GetPosition(createReplication.Pos()),
                    "Neither PASSWORD nor PASSWORD_SECRET_NAME are provided"));
                return SyncError();
            }

            if (const auto& x = settings.Settings.IamCredentials; x && !x->ServiceAccountId) {
                ctx.AddError(TIssue(ctx.GetPosition(createReplication.Pos()),
                    "SERVICE_ACCOUNT_ID is not provided"));
                return SyncError();
            }

            if (const auto& x = settings.Settings.IamCredentials; x && !x->InitialToken.Token && !x->InitialToken.TokenSecretName) {
                ctx.AddError(TIssue(ctx.GetPosition(createReplication.Pos()),
                    "Neither INITIAL_TOKEN nor INITIAL_TOKEN_SECRET_NAME are provided"));
                return SyncError();
            }

            auto cluster = TString(createReplication.DataSink().Cluster());
            auto future = Gateway->CreateReplication(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing CREATE ASYNC REPLICATION");
        }

        if (auto maybeAlterReplication = TMaybeNode<TKiAlterReplication>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto alterReplication = maybeAlterReplication.Cast();

            TAlterReplicationSettings settings;
            settings.Name = TString(alterReplication.Replication());

            if (!ParseAsyncReplicationSettings(
                settings.Settings, alterReplication.ReplicationSettings(), ctx, alterReplication.Pos(),
                SessionCtx->Config().FeatureFlags.GetDisableOldSecretCreation())
            ) {
                return SyncError();
            }

            if (!ValidateAlterIamSettings(alterReplication.ReplicationSettings(), ctx)) {
                return SyncError();
            }

            auto cluster = TString(alterReplication.DataSink().Cluster());
            auto future = Gateway->AlterReplication(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing ALTER ASYNC REPLICATION");
        }

        if (auto maybeDropReplication = TMaybeNode<TKiDropReplication>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto dropReplication = maybeDropReplication.Cast();

            TDropReplicationSettings settings;
            settings.Name = TString(dropReplication.Replication());
            settings.Cascade = (dropReplication.Cascade().Value() == "1");
            if (const auto cleanup = dropReplication.SourceCleanup()) {
                settings.SourceCleanup = cleanup.Cast().Value() == "abandon"
                    ? NKikimrReplication::SOURCE_CLEANUP_POLICY_ABANDON
                    : NKikimrReplication::SOURCE_CLEANUP_POLICY_DROP;
            }

            auto cluster = TString(dropReplication.DataSink().Cluster());
            auto future = Gateway->DropReplication(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing DROP ASYNC REPLICATION");
        }

        if (auto maybeCreateTransfer = TMaybeNode<TKiCreateTransfer>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto createTransfer = maybeCreateTransfer.Cast();

            TCreateTransferSettings settings;
            settings.Name = TString(createTransfer.Transfer());

            settings.Target = std::tuple<TString, TString, TString>{
                createTransfer.Source(),
                createTransfer.Target(),
                createTransfer.TransformLambda()
            };

            if (!ParseTransferSettings(
                settings.Settings,
                createTransfer.TransferSettings(),
                ctx,
                createTransfer.Pos(),
                SessionCtx->Config().FeatureFlags.GetDisableOldSecretCreation())
            ) {
                return SyncError();
            }

            if (!settings.Settings.Endpoint ^ !settings.Settings.Database) {
                ctx.AddError(TIssue(ctx.GetPosition(createTransfer.Pos()),
                    "Neither CONNECTION_STRING nor ENDPOINT/DATABASE are provided"));
                return SyncError();
            }

            if (const auto& x = settings.Settings.StaticCredentials; x && !x->UserName) {
                ctx.AddError(TIssue(ctx.GetPosition(createTransfer.Pos()),
                    "USER is not provided"));
                return SyncError();
            }

            if (const auto& x = settings.Settings.StaticCredentials; x && !x->Password && !x->PasswordSecretName) {
                ctx.AddError(TIssue(ctx.GetPosition(createTransfer.Pos()),
                    "Neither PASSWORD nor PASSWORD_SECRET_NAME are provided"));
                return SyncError();
            }

            if (const auto& x = settings.Settings.IamCredentials; x && !x->ServiceAccountId) {
                ctx.AddError(TIssue(ctx.GetPosition(createTransfer.Pos()),
                    "SERVICE_ACCOUNT_ID is not provided"));
                return SyncError();
            }

            if (const auto& x = settings.Settings.IamCredentials; x && !x->InitialToken.Token && !x->InitialToken.TokenSecretName) {
                ctx.AddError(TIssue(ctx.GetPosition(createTransfer.Pos()),
                    "Neither INITIAL_TOKEN nor INITIAL_TOKEN_SECRET_NAME are provided"));
                return SyncError();
            }

            auto cluster = TString(createTransfer.DataSink().Cluster());
            auto future = Gateway->CreateTransfer(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing CREATE TRANSFER");
        }

        if (auto maybeAlterTransfer = TMaybeNode<TKiAlterTransfer>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto alterTransfer = maybeAlterTransfer.Cast();

            TAlterTransferSettings settings;
            settings.Name = TString(alterTransfer.Transfer());
            settings.TranformLambda = alterTransfer.TransformLambda();

            if (!ParseTransferSettings(settings.Settings, alterTransfer.TransferSettings(), ctx, alterTransfer.Pos(),
                SessionCtx->Config().FeatureFlags.GetDisableOldSecretCreation())
            ) {
                return SyncError();
            }

            if (!ValidateAlterIamSettings(alterTransfer.TransferSettings(), ctx)) {
                return SyncError();
            }

            auto cluster = TString(alterTransfer.DataSink().Cluster());
            auto future = Gateway->AlterTransfer(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing ALTER TRANSFER");
        }

        if (auto maybeDropTransfer = TMaybeNode<TKiDropTransfer>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto dropTransfer = maybeDropTransfer.Cast();

            TDropTransferSettings settings;
            settings.Name = TString(dropTransfer.Transfer());
            settings.Cascade = (dropTransfer.Cascade().Value() == "1");

            auto cluster = TString(dropTransfer.DataSink().Cluster());
            auto future = Gateway->DropTransfer(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing DROP TRANSFER");
        }

        if (auto maybeGrantPermissions = TMaybeNode<TKiModifyPermissions>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeGrantPermissions.Cast().DataSink().Cluster());
            TModifyPermissionsSettings settings = ParsePermissionsSettings(maybeGrantPermissions.Cast());

            auto future = Gateway->ModifyPermissions(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing MODIFY PERMISSIONS");
        }

        if (auto maybeCreateUser = TMaybeNode<TKiCreateUser>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeCreateUser.Cast().DataSink().Cluster());
            TCreateUserSettings createUserSettings = ParseCreateUserSettings(maybeCreateUser.Cast());

            auto future = Gateway->CreateUser(cluster, createUserSettings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing CREATE USER");
        }

        if (auto maybeAlterUser = TMaybeNode<TKiAlterUser>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeAlterUser.Cast().DataSink().Cluster());
            TAlterUserSettings alterUserSettings = ParseAlterUserSettings(maybeAlterUser.Cast());

            auto future = Gateway->AlterUser(cluster, alterUserSettings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing ALTER USER");
        }

        if (auto maybeDropUser = TMaybeNode<TKiDropUser>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeDropUser.Cast().DataSink().Cluster());
            TDropUserSettings dropUserSettings = ParseDropUserSettings(maybeDropUser.Cast());

            auto future = Gateway->DropUser(cluster, dropUserSettings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing DROP USER");
        }

        if (auto kiObject = TMaybeNode<TKiUpsertObject>(input)) {
            return TUpsertObjectTransformer("UPSERT OBJECT", Gateway, SessionCtx).Execute(kiObject.Cast(), input, ctx);
        }

        if (auto kiObject = TMaybeNode<TKiCreateObject>(input)) {
            return TCreateObjectTransformer("CREATE OBJECT", Gateway, SessionCtx).Execute(kiObject.Cast(), input, ctx);
        }

        if (auto kiObject = TMaybeNode<TKiAlterObject>(input)) {
            return TAlterObjectTransformer("ALTER OBJECT", Gateway, SessionCtx).Execute(kiObject.Cast(), input, ctx);
        }

        if (auto kiObject = TMaybeNode<TKiDropObject>(input)) {
            return TDropObjectTransformer("DROP OBJECT", Gateway, SessionCtx).Execute(kiObject.Cast(), input, ctx);
        }

        if (auto killSession = TMaybeNode<TKiKillSession>(input)) {
            auto requireStatus = RequireChild(*input, TKiKillSession::idx_World);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            const auto node = killSession.Cast();
            const auto parameter = node.SessionId().Maybe<TCoParameter>();
            const TString target = parameter
                ? parameter.Cast().Name().StringValue()
                : node.SessionId().Cast<TCoUtf8>().Literal().StringValue();
            auto future = Gateway->KillSession(TString(node.DataSink().Cluster()), target, bool(parameter));
            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult&, const TExprNode::TPtr& input, TExprContext& ctx) {
                    return ctx.NewWorld(input->Pos());
                }, "Preparing KILL SESSION");
        }

        if (auto maybeCreateGroup = TMaybeNode<TKiCreateGroup>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeCreateGroup.Cast().DataSink().Cluster());
            TCreateGroupSettings createGroupSettings = ParseCreateGroupSettings(maybeCreateGroup.Cast());

            auto future = Gateway->CreateGroup(cluster, createGroupSettings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing CREATE GROUP");
        }

        if (auto maybeAlterGroup = TMaybeNode<TKiAlterGroup>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeAlterGroup.Cast().DataSink().Cluster());
            TAlterGroupSettings alterGroupSettings = ParseAlterGroupSettings(maybeAlterGroup.Cast());

            auto future = Gateway->AlterGroup(cluster, alterGroupSettings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing ALTER GROUP");
        }

        if (auto maybeRenameGroup = TMaybeNode<TKiRenameGroup>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeRenameGroup.Cast().DataSink().Cluster());
            TRenameGroupSettings renameGroupSettings = ParseRenameGroupSettings(maybeRenameGroup.Cast());

            auto future = Gateway->RenameGroup(cluster, renameGroupSettings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing RENAME GROUP");
        }

        if (auto maybeDropGroup = TMaybeNode<TKiDropGroup>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto cluster = TString(maybeDropGroup.Cast().DataSink().Cluster());
            TDropGroupSettings dropGroupSettings = ParseDropGroupSettings(maybeDropGroup.Cast());

            auto future = Gateway->DropGroup(cluster, dropGroupSettings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing DROP GROUP");
        }

        if (auto maybePgDropObject = TMaybeNode<TPgDropObject>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }
            auto pgDrop = maybePgDropObject.Cast();

            auto cluster = TString(pgDrop.DataSink().Cluster());
            const auto type = TString(pgDrop.TypeId().Value());
            const auto objectName = TString(pgDrop.ObjectId().Value());

            if (type == "pgIndex") {
                // TODO: KIKIMR-19695
                ctx.AddError(TIssue(ctx.GetPosition(pgDrop.Pos()),
                                    TStringBuilder() << "DROP INDEX for Postgres indexes is not implemented yet"));
                return SyncError();
            } else {
                ctx.AddError(TIssue(ctx.GetPosition(pgDrop.TypeId().Pos()),
                                    TStringBuilder() << "Unknown PgDrop operation: " << type));
                return SyncError();
            }
        }

        if (auto maybeAnalyze = TMaybeNode<TKiAnalyzeTable>(input)) {
            if (!SessionCtx->Config().FeatureFlags.GetEnableColumnStatistics()) {
                ctx.AddError(TIssue("ANALYZE command is not supported because `EnableColumnStatistics` feature flag is off"));
                return SyncError();
            }

            auto cluster = TString(maybeAnalyze.Cast().DataSink().Cluster());

            TAnalyzeSettings analyzeSettings = ParseAnalyzeSettings(maybeAnalyze.Cast());

            auto future = Gateway->Analyze(cluster, analyzeSettings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing ANALYZE");
        }

        if (auto maybeCreateBackupCollection = TMaybeNode<TKiCreateBackupCollection>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto createBackupCollection = maybeCreateBackupCollection.Cast();

            TCreateBackupCollectionSettings settings;
            settings.Name = TString(createBackupCollection.BackupCollection());
            settings.Prefix = TString(createBackupCollection.Prefix());

            TVector<TCreateBackupCollectionSettings::TTable> tables;

            for (auto entry: createBackupCollection.Entries()) {
                auto type = entry.Type().Cast<TCoAtom>().StringValue();
                if (type == "database") {
                    ctx.AddError(TIssue(ctx.GetPosition(entry.Type().Pos()),
                                        TStringBuilder() << "DATABASE is not implemented yet"));
                    return SyncError();
                } else if (type == "table") {
                    YQL_ENSURE(entry.Path());
                    auto path = entry.Path().Cast().StringValue();
                    tables.emplace_back(TCreateBackupCollectionSettings::TTable{path});
                }
            }

            settings.Entries = tables;

            if (!ParseBackupCollectionSettings(settings.Settings, createBackupCollection.BackupCollectionSettings(), ctx, createBackupCollection.Pos())) {
                return SyncError();
            }

            auto cluster = TString(createBackupCollection.DataSink().Cluster());
            auto future = Gateway->CreateBackupCollection(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing CREATE BACKUP COLLECTION");
        }

        if (auto maybeAlterBackupCollection = TMaybeNode<TKiAlterBackupCollection>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto alterBackupCollection = maybeAlterBackupCollection.Cast();

            TAlterBackupCollectionSettings settings;
            settings.Name = TString(alterBackupCollection.BackupCollection());
            settings.Prefix = TString(alterBackupCollection.Prefix());

            if (!ParseBackupCollectionSettings(settings.Settings, alterBackupCollection.BackupCollectionSettings(), ctx, alterBackupCollection.Pos())) {
                return SyncError();
            }

            auto cluster = TString(alterBackupCollection.DataSink().Cluster());
            auto future = Gateway->AlterBackupCollection(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing ALTER BACKUP COLLECTION");
        }

        if (auto maybeDropBackupCollection = TMaybeNode<TKiDropBackupCollection>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto dropBackupCollection = maybeDropBackupCollection.Cast();

            TDropBackupCollectionSettings settings;
            settings.Name = TString(dropBackupCollection.BackupCollection());
            settings.Prefix = TString(dropBackupCollection.Prefix());
            settings.Cascade = (dropBackupCollection.Cascade().Value() == "1");

            auto cluster = TString(dropBackupCollection.DataSink().Cluster());
            auto future = Gateway->DropBackupCollection(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing DROP BACKUP COLLECTION");
        }

        if (auto maybeBackup = TMaybeNode<TKiBackup>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto backup = maybeBackup.Cast();

            TBackupSettings settings;
            settings.Name = TString(backup.BackupCollection());

            auto cluster = TString(backup.DataSink().Cluster());
            auto future = Gateway->Backup(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing BACKUP");
        }

        if (auto maybeBackupIncremental = TMaybeNode<TKiBackupIncremental>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto backupIncremental = maybeBackupIncremental.Cast();

            TBackupSettings settings;
            settings.Name = TString(backupIncremental.BackupCollection());

            auto cluster = TString(backupIncremental.DataSink().Cluster());
            auto future = Gateway->BackupIncremental(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing BACKUP INCREMENTAL");
        }

        if (auto maybeRestore = TMaybeNode<TKiRestore>(input)) {
            auto requireStatus = RequireChild(*input, 0);
            if (requireStatus.Level != TStatus::Ok) {
                return SyncStatus(requireStatus);
            }

            auto restore = maybeRestore.Cast();

            TBackupSettings settings;
            settings.Name = TString(restore.BackupCollection());

            auto cluster = TString(restore.DataSink().Cluster());
            auto future = Gateway->Restore(cluster, settings);

            return WrapFuture(future,
                [](const IKikimrGateway::TGenericResult& res, const TExprNode::TPtr& input, TExprContext& ctx) {
                Y_UNUSED(res);
                auto resultNode = ctx.NewWorld(input->Pos());
                return resultNode;
            }, "Executing RESTORE");
        }

        if (auto kiObject = TMaybeNode<TKiCreateSecret>(input)) {
            return TCreateSecretTransformer("CREATE SECRET", Gateway, SessionCtx).Execute(kiObject.Cast(), input);
        }
        if (auto kiObject = TMaybeNode<TKiAlterSecret>(input)) {
            return TAlterSecretTransformer("ALTER SECRET", Gateway, SessionCtx).Execute(kiObject.Cast(), input);
        }
        if (auto kiObject = TMaybeNode<TKiDropSecret>(input)) {
            return TDropSecretTransformer("DROP SECRET", Gateway, SessionCtx).Execute(kiObject.Cast(), input);
        }

        ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), TStringBuilder()
            << "(Kikimr DataSink) Failed to execute node: " << input->Content()));
        return SyncError();
    }

private:
    template <typename TProto>
    bool ParseDataPlacementSettings(TCoNameValueTupleList settings, TProto* proto, TStringBuf entity, TExprContext& ctx)
    {
        for (auto setting : settings) {
            const auto name = setting.Name().Value();
            if constexpr (std::is_same_v<TProto, Ydb::Table::Tier>) {
                if (name == "key_index_in_descriptor" || name == "group_indexes_in_descriptor") {
                    const bool value = FromString<bool>(setting.Value().Cast<TCoBool>().Literal().Value());
                    if (name == "key_index_in_descriptor") {
                        proto->set_key_index_in_descriptor(value);
                    } else {
                        proto->set_group_indexes_in_descriptor(value);
                    }
                    continue;
                }
            }
            if (name == "name") {
                proto->set_name(TString(setting.Value().Cast<TCoAtom>().Value()));
            } else if (name == "data") {
                const auto data = TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                proto->mutable_data()->set_media(data);
            } else if (name == "compression") {
                const auto compression = TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                const auto normalized = to_lower(compression);
                if (normalized == "off") {
                    proto->set_compression(TProto::COMPRESSION_NONE);
                } else if (normalized == "lz4") {
                    proto->set_compression(TProto::COMPRESSION_LZ4);
                } else if (normalized == "zstd") {
                    proto->set_compression(TProto::COMPRESSION_ZSTD);
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << "Unknown compression '" << compression << "' for a " << entity));
                    return false;
                }
            } else if (name == "compression_level") {
                const auto level = FromString<i32>(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                proto->set_compression_level(level);
            } else if (name == "cache_mode") {
                if (!SessionCtx->Config().FeatureFlags.GetEnableTableCacheModes()) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()), "Setting cache_mode is not allowed"));
                    return false;
                }
                const auto cacheMode = TString(setting.Value().Cast<TCoDataCtor>().Literal().Cast<TCoAtom>().Value());
                const auto normalized = to_lower(cacheMode);
                if (normalized == "regular") {
                    proto->set_cache_mode(TProto::CACHE_MODE_REGULAR);
                } else if (normalized == "in_memory") {
                    proto->set_cache_mode(TProto::CACHE_MODE_IN_MEMORY);
                } else {
                    ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                        TStringBuilder() << "Unknown cache mode '" << cacheMode << "' for a " << entity));
                    return false;
                }
            } else {
                ctx.AddError(TIssue(ctx.GetPosition(setting.Name().Pos()),
                    TStringBuilder() << "Unknown " << entity << " setting name: " << name));
                return false;
            }
        }
        return true;
    }

    using TExecuteRunFunc = std::function<TIntrusivePtr<IKikimrQueryExecutor::TAsyncQueryResult>(
        const IKikimrQueryExecutor::TExecuteSettings& settings)>;
    using TExecuteFinalizeFunc = std::function<void(TExprBase node, const IKikimrQueryExecutor::TQueryResult& result,
        TExprContext& ctx)>;

    static TString GetCreateTableDebugString(ETableType tableType) {
        switch (tableType) {
            case ETableType::ExternalTable:
                return "Executing CREATE EXTERNAL TABLE";
            case ETableType::TableStore:
                return "Executing CREATE TABLESTORE";
            case ETableType::Table:
            case ETableType::Unknown:
                return "Executing CREATE TABLE";
        }
    }

    static TString GetDropTableDebugString(ETableType tableType) {
        switch (tableType) {
            case ETableType::ExternalTable:
                return "Executing DROP EXTERNAL TABLE";
            case ETableType::TableStore:
                return "Executing DROP TABLESTORE";
            case ETableType::Table:
            case ETableType::Unknown:
                return "Executing DROP TABLE";
        }
    }

    std::pair<IGraphTransformer::TStatus, TAsyncTransformCallbackFuture> PerformExecution(TExprBase node,
        TExprContext& ctx, const TString& cluster, TMaybe<TString> mode,
        const TExecuteRunFunc& runFunc, const TExecuteFinalizeFunc& finalizeFunc)
    {
        if (node.Ref().GetState() == TExprNode::EState::ExecutionComplete) {
            return SyncOk();
        }

        auto resultId = node.Ref().UniqueId();

        TIntrusivePtr<IKikimrQueryExecutor::TAsyncQueryResult> asyncResult;
        if (auto resultPtr = SessionCtx->Query().InProgress.FindPtr(resultId)) {
            asyncResult = *resultPtr;
        } else {
            auto config = SessionCtx->Config().Snapshot();

            IKikimrQueryExecutor::TExecuteSettings settings;
            settings.CommitTx = true;
            if (mode) {
                if (*mode == KikimrCommitModeFlush()) {
                    settings.CommitTx = false;
                }

                if (*mode == KikimrCommitModeRollback()) {
                    settings.CommitTx = false;
                    settings.RollbackTx = true;
                }
            }

            const auto& scanQuery = config->ScanQuery.Get(cluster);
            if (scanQuery) {
                settings.UseScanQuery = scanQuery.GetRef();
            }

            settings.StatsMode = SessionCtx->Query().StatsMode;

            asyncResult = runFunc(settings);

            auto insertResult = SessionCtx->Query().InProgress.insert(std::make_pair(resultId, asyncResult));
            YQL_ENSURE(insertResult.second);
        }

        YQL_ENSURE(asyncResult);

        if (asyncResult->HasResult()) {
            SessionCtx->Query().InProgress.erase(resultId);

            auto result = asyncResult->GetResult();
            if (!result.Success()) {
                node.Ptr()->SetState(TExprNode::EState::Error);

                return std::make_pair(IGraphTransformer::TStatus::Error, TAsyncTransformCallbackFuture());
            }

            auto insertResult = SessionCtx->Query().Results.emplace(resultId, std::move(result));
            YQL_ENSURE(insertResult.second);

            SessionCtx->Query().ExecutionOrder.push_back(resultId);

            node.Ptr()->SetState(TExprNode::EState::ExecutionComplete);
            node.Ptr()->SetResult(ctx.NewAtom(node.Pos(), ToString(resultId)));

            if (finalizeFunc) {
                finalizeFunc(node, insertResult.first->second, ctx);
            }

            return std::make_pair(IGraphTransformer::TStatus::Ok, TAsyncTransformCallbackFuture());
        }

        return std::make_pair(IGraphTransformer::TStatus::Async, asyncResult->Continue().Apply(
            [](const TFuture<bool>& future) {
                Y_UNUSED(future);

                return TAsyncTransformCallback(
                    [](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
                        Y_UNUSED(ctx);
                        output = input;

                        input->SetState(TExprNode::EState::ExecutionRequired);
                        return IGraphTransformer::TStatus::Repeat;
                    });
            }));
    }

    std::pair<IGraphTransformer::TStatus, TAsyncTransformCallbackFuture> RunKiExecDataQuery(TExprContext& ctx,
        const TKiExecDataQuery& execQuery)
    {
        auto cluster = TString(execQuery.DataSink().Cluster());
        auto settings = TKiExecDataQuerySettings::Parse(execQuery);

        auto runFunc = [this, cluster, execQuery, &ctx](const IKikimrQueryExecutor::TExecuteSettings& settings)
            -> TIntrusivePtr<IKikimrQueryExecutor::TAsyncQueryResult>
        {
            return QueryExecutor->ExecuteDataQuery(cluster, execQuery.QueryBlocks().Ptr(), ctx, settings);
        };

        auto finalizeFunc = [] (TExprBase node, const IKikimrQueryExecutor::TQueryResult& result, TExprContext& ctx) {
            FillExecDataQueryAst(node.Cast<TKiExecDataQuery>(), result.QueryAst, ctx);
        };

        return PerformExecution(execQuery, ctx, cluster, settings.Mode, runFunc, finalizeFunc);
    }

    std::pair<bool, TIssues> ApplyTableOperations(const TString& cluster, const TVector<NKqpProto::TKqpTableOp>& tableOps)
    {
        auto queryType = SessionCtx->Query().Type;
        TVector<NKqpProto::TKqpTableInfo> tableInfo;

        for (const auto& op : tableOps) {
            auto table = op.GetTable();
            auto operation = static_cast<TYdbOperation>(op.GetOperation());
            const auto& desc = SessionCtx->Tables().GetTable(cluster, table);
            YQL_ENSURE(desc.Metadata);
            TableDescriptionToTableInfo(desc, operation, tableInfo);
        }

        if (!SessionCtx->HasTx()) {
            TKikimrTransactionContextBase emptyCtx;
            emptyCtx.SetTempTables(SessionCtx->GetTempTablesState());
            return emptyCtx.ApplyTableOperations(tableOps, tableInfo, queryType);
        }

        return SessionCtx->Tx().ApplyTableOperations(tableOps, tableInfo, queryType);
    }

    bool ApplyDdlOperation(const TString& cluster, TPositionHandle pos, const TString& table,
        TYdbOperation op, TExprContext& ctx)
    {
        YQL_ENSURE(op & KikimrSchemeOps());

        auto position = ctx.GetPosition(pos);

        NKqpProto::TKqpTableOp protoOp;
        protoOp.MutablePosition()->SetRow(position.Row);
        protoOp.MutablePosition()->SetColumn(position.Column);
        protoOp.SetTable(table);
        protoOp.SetOperation((ui32)op);

        auto [success, issues] = ApplyTableOperations(cluster, {protoOp});
        for (auto& i : issues) {
            ctx.AddError(std::move(i));
        }
        return success;
    }

    bool ParseEncodingSettings(
        const TExprList& alterColumnList,
        NKikimrKqp::TKqpColumnMetadataProto* columnDest,
        TExprContext& ctx,
        EKikimrTableKind tableKind)
    {
        auto encodingList = alterColumnList.Item(1).Cast<TExprList>();
        if (tableKind != EKikimrTableKind::Olap && tableKind != EKikimrTableKind::Unspecified) {
            ctx.AddError(TIssue(ctx.GetPosition(encodingList.Pos()), "Column encoding is supported only for column tables"));
            return false;
        }

        if (encodingList.Empty()) {
            columnDest->AddEncoding();
            return true;
        } else if (encodingList.Size() > 1) {
            ctx.AddError(TIssue(ctx.GetPosition(encodingList.Pos()), "Invalid column encoding parameters"));
            return false;
        }

        auto config = encodingList.Item(0).Cast<TExprList>();
        if (config.Size() != 1) {
            ctx.AddError(TIssue(ctx.GetPosition(encodingList.Pos()), "Invalid column encoding parameters"));
            return false;
        }

        TString encodingName;
        auto pair = config.Item(0).Cast<TExprList>();
        if (pair.Size() >= 2 && pair.Item(0).Cast<TCoAtom>().Value() == "name" && encodingName.empty()) {
            encodingName = to_lower(TString(pair.Item(1).Cast<TCoAtom>().Value()));
        } else {
            ctx.AddError(TIssue(ctx.GetPosition(encodingList.Pos()), "Invalid column encoding parameters"));
            return false;
        }

        if (encodingName == "dict") {
            if (!SessionCtx->Config().FeatureFlags.GetEnableCsDictionaryEncoding()) {
                ctx.AddError(TIssue(ctx.GetPosition(encodingList.Pos()), TStringBuilder()
                    << "ENCODING(DICT) is disabled."));
                return false;
            }
            columnDest->AddEncoding()->MutableDictionary();
        } else if (encodingName == "off") {
            columnDest->AddEncoding()->MutablePlain();
        } else {
            ctx.AddError(TIssue(ctx.GetPosition(encodingList.Pos()), "Invalid column encoding parameters"));
            return false;
        }

        return true;
    }

private:
    TFuture<IKikimrGateway::TGenericResult> CreateExternalTable(
        TString cluster, TKiCreateTable create, const TTableSettings& tableSettings)
    {
        using TResult = IKikimrGateway::TGenericResult;
        auto settings = ParseCreateExternalTableSettings(create, tableSettings);
        const bool existingOk = create.ExistingOk().Value() == "1";
        const bool replaceIfExists = create.ReplaceIfExists().Value() == "1";
        std::optional<bool> validate;
        TString partitionedBy;
        auto& parameters = settings.SourceTypeParameters;
        for (auto it = parameters.begin(); it != parameters.end();) {
            const auto key = to_lower(it->first);
            if (key == "partitioned_by") {
                partitionedBy = it->second;
            }
            if (key != "validate") {
                ++it;
                continue;
            }
            if (validate) {
                co_return ResultFromIssues<TResult>(TIssuesIds::KIKIMR_BAD_REQUEST, "Duplicate VALIDATE option", {});
            }
            const auto value = to_lower(it->second);
            if (value != "true" && value != "false") {
                co_return ResultFromIssues<TResult>(TIssuesIds::KIKIMR_BAD_REQUEST, "VALIDATE must be 'true' or 'false'", {});
            }
            validate = value == "true";
            it = parameters.erase(it);
        }

        auto gateway = Gateway;
        const bool validateLocation = validate.value_or(true);
        if (SessionCtx->Query().PrepareOnly) {
            // Defer I/O to execution. Keep ordinary prepared DDL usable by schema import.
            if (!validateLocation) {
                parameters.emplace_back("validate", "false");
            }
        } else if (validateLocation) {
            const auto deadline = SessionCtx->Query().Deadlines.TimeoutAt;
            if (!ValidationCancellation.stop_possible()) {
                ValidationCancellation = std::stop_source();
            }
            auto result = co_await ValidateExternalTable(
                existingOk && !replaceIfExists ? settings.ExternalTable : TString{},
                settings.DataSourcePath, settings.Location, std::move(partitionedBy), ExternalSourceFactory,
                [gateway, cluster](const TString& path, const IKikimrGateway::TLoadTableMetadataSettings& options) {
                    return gateway->LoadTableMetadata(cluster, path, options);
                }, {.Deadline = deadline ? deadline : TInstant::Max(), .Cancellation = ValidationCancellation.get_token()});
            if (!result.Success()) {
                co_return result;
            }
            settings.ValidationGuard = std::move(result.Guard);
        }
        co_return co_await gateway->CreateExternalTable(cluster, settings, true, existingOk, replaceIfExists);
    }

    TIntrusivePtr<IKikimrGateway> Gateway;
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
    TIntrusivePtr<IKikimrQueryExecutor> QueryExecutor;
    NKikimr::NExternalSource::IExternalSourceFactory::TPtr ExternalSourceFactory;
    std::stop_source ValidationCancellation{std::nostopstate};
};

} // anonymous namespace

TAutoPtr<IGraphTransformer> CreateKiSourceCallableExecutionTransformer(
    TIntrusivePtr<IKikimrGateway> gateway,
    TIntrusivePtr<TKikimrSessionContext> sessionCtx,
    TTypeAnnotationContext& types)
{
    return new TKiSourceCallableExecutionTransformer(gateway, sessionCtx, types);
}

TAutoPtr<IGraphTransformer> CreateKiSinkCallableExecutionTransformer(
    TIntrusivePtr<IKikimrGateway> gateway,
    TIntrusivePtr<TKikimrSessionContext> sessionCtx,
    TIntrusivePtr<IKikimrQueryExecutor> queryExecutor,
    const NKikimr::NExternalSource::IExternalSourceFactory::TPtr& externalSourceFactory)
{
    return new TKiSinkCallableExecutionTransformer(gateway, sessionCtx, queryExecutor, externalSourceFactory);
}

} // namespace NYql
