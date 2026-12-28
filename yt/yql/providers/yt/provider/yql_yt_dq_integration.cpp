#include "yql_yt_dq_integration.h"
#include "yql_yt_table.h"
#include "yql_yt_mkql_compiler.h"
#include "yql_yt_helpers.h"
#include "yql_yt_op_settings.h"
#include "yql_yt_provider_impl.h"

#include <yt/yql/providers/yt/expr_nodes/yql_yt_expr_nodes.h>
#include <yt/yql/providers/yt/common/yql_configuration.h>
#include <yt/yql/providers/yt/lib/yson_helpers/yson_helpers.h>
#include <yt/yql/providers/yt/lib/yt_rpc_helpers/dq_writer_options.h>
#include <yt/yql/providers/yt/proto/source.pb.h>

#include <yql/essentials/providers/common/dq/yql_dq_integration_impl.h>
#include <yql/essentials/providers/common/codec/yql_codec_type_flags.h>
#include <yql/essentials/providers/common/config/yql_dispatch.h>
#include <yql/essentials/providers/result/expr_nodes/yql_res_expr_nodes.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/dq_expr_nodes/dq_expr_nodes.h>
#include <yql/essentials/core/dqs_expr_nodes/dqs_expr_nodes.h>
#include <yql/essentials/core/yql_type_helpers.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/utils/log/log.h>

#include <yt/cpp/mapreduce/common/helpers.h>

#include <library/cpp/iterator/enumerate.h>
#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/yson/node/node.h>

#include <util/generic/size_literals.h>
#include <util/generic/utility.h>


namespace NYql {

static const THashSet<TStringBuf> UNSUPPORTED_YT_PRAGMAS = {"maxrowweight",  "layerpaths", "dockerimage", "operationspec", "networkproject", "staticnetworkproject"};
static const THashSet<TStringBuf> POOL_TREES_WHITELIST = {"physical",  "cloud", "cloud_default"};

using namespace NNodes;
using namespace NNodes::NDq;

bool CheckSupportedTypesOld(const TTypeAnnotationNode::TListType& typesToCheck, const TSet<TString>& supportedTypes, const TSet<NUdf::EDataSlot>& supportedDataTypes, std::function<void(const TString&)> unsupportedTypeHandler) {
    TSet<ETypeAnnotationKind> supported;
    for (const auto &e: supportedTypes) {
        if (e == "pg") {
            supported.insert(ETypeAnnotationKind::Pg);
        } else if (e == "tuple") {
            supported.emplace(ETypeAnnotationKind::Tuple);
        } else if (e == "struct") {
            supported.emplace(ETypeAnnotationKind::Struct);
        } else if (e == "dict") {
            supported.emplace(ETypeAnnotationKind::Dict);
        } else if (e == "list") {
            supported.emplace(ETypeAnnotationKind::List);
        } else if (e == "variant") {
            supported.emplace(ETypeAnnotationKind::Variant);
        } else {
            // Unknown type
            unsupportedTypeHandler(TStringBuilder() << "unknown type: " << e);
            return false;
        }
    }
    if (supportedDataTypes.size()) {
        supported.emplace(ETypeAnnotationKind::Data);
    }
    auto checkType = [&] (const TTypeAnnotationNode* type) {
            if (type->GetKind() == ETypeAnnotationKind::Data) {
            if (!supported.contains(ETypeAnnotationKind::Data)) {
                unsupportedTypeHandler(TStringBuilder() << "unsupported data types");
                return false;
            }
            if (!supportedDataTypes.contains(type->Cast<TDataExprType>()->GetSlot())) {
                unsupportedTypeHandler(TStringBuilder() << "unsupported data type: " << type->Cast<TDataExprType>()->GetSlot());
                return false;
            }
        } else if (type->GetKind() == ETypeAnnotationKind::Pg) {
            if (!supported.contains(ETypeAnnotationKind::Pg)) {
                unsupportedTypeHandler(TStringBuilder() << "unsupported pg");
                return false;
            }
            auto name = type->Cast<TPgExprType>()->GetName();
            if (name == "float4" && !supportedDataTypes.contains(NUdf::EDataSlot::Float)) {
                unsupportedTypeHandler(TStringBuilder() << "PgFloat4 unsupported yet since float is no supported");
                return false;
            }
        } else {
            unsupportedTypeHandler(TStringBuilder() << "unsupported annotation kind: " << type->GetKind());
            return false;
        }
        return true;
    };

    TVector<const TTypeAnnotationNode*> stack(typesToCheck.begin(), typesToCheck.end());
    while (!stack.empty()) {
        auto el = stack.back();
        stack.pop_back();
        if (el->GetKind() == ETypeAnnotationKind::Optional) {
            stack.push_back(el->Cast<TOptionalExprType>()->GetItemType());
            continue;
        }
        if (!supported.contains(el->GetKind())) {
            unsupportedTypeHandler(TStringBuilder() << "unsupported " << el->GetKind());
            return false;
        }
        if (el->GetKind() == ETypeAnnotationKind::Tuple) {
            for (auto e: el->Cast<TTupleExprType>()->GetItems()) {
                stack.push_back(e);
            }
            continue;
        } else if (el->GetKind() == ETypeAnnotationKind::Struct) {
            for (auto e: el->Cast<TStructExprType>()->GetItems()) {
                stack.push_back(e->GetItemType());
            }
            continue;
        } else if (el->GetKind() == ETypeAnnotationKind::List) {
            stack.push_back(el->Cast<TListExprType>()->GetItemType());
            continue;
        } else if (el->GetKind() == ETypeAnnotationKind::Dict) {
            stack.push_back(el->Cast<TDictExprType>()->GetKeyType());
            stack.push_back(el->Cast<TDictExprType>()->GetPayloadType());
            continue;
        } else if (el->GetKind() == ETypeAnnotationKind::Variant) {
            stack.push_back(el->Cast<TVariantExprType>()->GetUnderlyingType());
            continue;
        }
        if (!checkType(el)) {
            return false;
        }
    }
    return true;
}

namespace {
    void BlockReaderAddInfo(TExprContext& ctx, const TPosition& pos, const TString& msg) {
        ctx.IssueManager.RaiseIssue(YqlIssue(pos, EYqlIssueCode::TIssuesIds_EIssueCode_INFO, "Can't use block reader: " + msg));
    }

    bool CheckBlockReaderSupportedTypes(const TSet<TString>& supportedTypes, const TSet<NUdf::EDataSlot>& supportedDataTypes, const TStructExprType* types, TExprContext& ctx, const TPosition& pos) {
        TTypeAnnotationNode::TListType typesToCheck;
        for (auto sub: types->GetItems()) {
            auto subT = sub->GetItemType();
            typesToCheck.push_back(subT);
        }

        return CheckSupportedTypesOld(typesToCheck, supportedTypes, supportedDataTypes, [&ctx, &pos](const TString& msg) {
            BlockReaderAddInfo(ctx, pos, msg);
        });
    }
};

class TYtDqIntegration: public TDqIntegrationBase {
public:
    TYtDqIntegration(TYtState::TWeakPtr state)
        : State_(state)
    {
    }

    TVector<TVector<ui64>> EstimateColumnStats(TExprContext& ctx, const TVector<TVector<TYtPathInfo::TPtr>>& groupIdPathInfos, ui64& sumAllTableSizes) {
        TVector<TVector<ui64>> groupIdColumnarStats;
        groupIdColumnarStats.reserve(groupIdPathInfos.size());
        TVector<bool> lookupsInfo;
        TVector<TYtPathInfo::TPtr> flattenPaths;
        for (const auto& pathInfos: groupIdPathInfos) {
            for (const auto& pathInfo: pathInfos) {
                auto hasLookup = pathInfo->Table->Meta && pathInfo->Table->Meta->Attrs.Value("optimize_for", "scan") == "lookup";
                lookupsInfo.push_back(hasLookup);
                if (!pathInfo->Table->Stat) {
                    continue;
                }
                if (hasLookup) {
                    continue;
                }
                flattenPaths.push_back(pathInfo);
            }
        }

        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        auto result = EstimateDataSize(flattenPaths, Nothing(), *ytState, ctx);
        size_t statIdx = 0;
        size_t pathIdx = 0;
        for (const auto& [idx, pathInfos]: Enumerate(groupIdPathInfos)) {
            TVector<ui64> columnarStatInner;
            columnarStatInner.reserve(pathInfos.size());
            for (auto& path: pathInfos) {
                const auto& tableInfo = *path->Table;
                if (lookupsInfo[pathIdx++] || !tableInfo.Stat) {
                    columnarStatInner.push_back(tableInfo.Stat ? tableInfo.Stat->DataSize : 0);
                    sumAllTableSizes += columnarStatInner.back();
                    continue;
                }
                columnarStatInner.push_back(result ? result->at(statIdx) : tableInfo.Stat->DataSize);
                sumAllTableSizes += columnarStatInner.back();
                ++statIdx;
            }
            groupIdColumnarStats.emplace_back(std::move(columnarStatInner));
        }
        return groupIdColumnarStats;
    }

    ui64 Partition(const TExprNode& node, TVector<TString>& serializedPartitions, TString* clusterName, TExprContext& ctx, const TPartitionSettings& settings) override
    {
        YQL_ENSURE(settings.DataSizePerJob.Defined());
        ui64 dataSizePerJob = *settings.DataSizePerJob;
        if (!TMaybeNode<TYtReadTable>(&node).IsValid()) {
            return 0;
        }

        const auto ytRead = TYtReadTable(&node);
        const auto cluster = ytRead.DataSource().Cluster().StringValue();

        if (clusterName) {
            *clusterName = cluster;
        }

        TVector<TVector<TYtPathInfo::TPtr>> groupIdPathInfos;
        bool hasErasure = false;
        ui64 chunksCount = 0;
        for (const auto& input : ytRead.Input()) {
            TVector<TYtPathInfo::TPtr> pathInfos;
            for (const auto& path : input.Paths()) {
                TYtPathInfo::TPtr pathInfo = new TYtPathInfo(path);
                pathInfos.push_back(pathInfo);
                if (pathInfo->Table->Meta && pathInfo->Table->Meta->Attrs.Value("erasure_codec", "none") != "none") {
                    hasErasure = true;
                }
                chunksCount += pathInfo->Table->Stat->ChunkCount;
            }
            groupIdPathInfos.push_back(pathInfos);
        }

        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        if (auto maxChunks = ytState->Configuration->MaxChunksForDqRead.Get().GetOrElse(DEFAULT_MAX_CHUNKS_FOR_DQ_READ); settings.CanFallback && chunksCount > maxChunks) {
            throw TFallbackError() << DqFallbackErrorMessageWrap( TStringBuilder() << "table with too many chunks: " << chunksCount << " > " << maxChunks);
        }

        if (hasErasure) {
            if (auto codecCpu = ytState->Configuration->ErasureCodecCpuForDq.Get(cluster)) {
                dataSizePerJob = Max(ui64(dataSizePerJob / *codecCpu), 10_KB);
            } else {
                hasErasure = false;
            }
        }

        auto maxTasks = settings.MaxPartitions;
        ui64 maxDataSizePerJob = 0;
        if (ytState->Configuration->_EnableYtPartitioning.Get(cluster).GetOrElse(false)) {
            TVector<TYtPathInfo::TPtr> paths;
            TVector<TString> keys;
            TMaybe<double> sample;
            for (const auto& [groupId, pathInfos] : Enumerate(groupIdPathInfos)) {
                if (auto sampleSetting = GetSetting(ytRead.Input().Item(groupId).Settings().Ref(), EYtSettingType::Sample)) {
                    sample = FromString<double>(sampleSetting->Child(1)->Child(1)->Content());
                }
                for (const auto& [pathId, pathInfo] : Enumerate(pathInfos)) {
                    auto tableName = pathInfo->Table->Name;
                    if (pathInfo->Table->IsAnonymous && !TYtTableInfo::HasSubstAnonymousLabel(pathInfo->Table->FromNode.Cast())) {
                        tableName = ytState->AnonymousLabels.Value(std::make_pair(cluster, tableName), TString());
                        YQL_ENSURE(tableName, "Unaccounted anonymous table: " << pathInfo->Table->Name);
                        pathInfo->Table->Name = tableName;
                    }
                    if (pathInfo->Table->Meta && pathInfo->Table->Meta->Attrs.Value("optimize_for", "scan") != "scan") {
                        pathInfo->Columns = nullptr;
                    }
                    paths.push_back(pathInfo);
                    keys.emplace_back(TStringBuilder() << groupId << "/" << pathId);
                }
            }
            if (sample && *sample > 0) {
                dataSizePerJob /= *sample;
            }

            auto res = ytState->Gateway->GetTablePartitions(NYql::IYtGateway::TGetTablePartitionsOptions(ytState->SessionId)
                .Cluster(cluster)
                .MaxPartitions(maxTasks)
                .DataSizePerJob(dataSizePerJob)
                .AdjustDataWeightPerPartition(!settings.CanFallback)
                .Config(ytState->Configuration->Snapshot())
                .Paths(std::move(paths)));
            if (!res.Success()) {
                const auto message = DqFallbackErrorMessageWrap("failed to partition table");
                YQL_CLOG(ERROR, ProviderDq) << message;
                auto issue = YqlIssue(TPosition(), TIssuesIds::DQ_GATEWAY_NEED_FALLBACK_ERROR, message);
                for (auto& subIssue: res.Issues()) {
                    issue.AddSubIssue(MakeIntrusive<TIssue>(subIssue));
                }

                if (settings.CanFallback) {
                    throw TFallbackError(MakeIntrusive<TIssue>(std::move(issue))) << message;
                } else {
                    ctx.IssueManager.RaiseIssue(issue);
                    throw TErrorException(TIssuesIds::DQ_GATEWAY_NEED_FALLBACK_ERROR) << message;
                }
            }

            serializedPartitions.reserve(res.Partitions.Partitions.size());
            for (const auto& partition : res.Partitions.Partitions) {
                NYT::TNode part = NYT::TNode::CreateMap();
                for (const auto& [pathId, path]: Enumerate(partition.TableRanges)) {
                    // n.b. we're expecting YT API to return ranges in the same order as they were passed
                    part[keys[pathId]] = NYT::PathToNode(path);
                }
                serializedPartitions.push_back(NYT::NodeToYsonString(part));
                YQL_CLOG(TRACE, ProviderDq) << "Partition: " << NYT::NodeToYsonString(part, ::NYson::EYsonFormat::Pretty);
            }
        } else {
            TVector<TVector<std::tuple<ui64, ui64, NYT::TRichYPath>>> partitionTuplesArr;
            ui64 sumAllTableSizes = 0;
            TVector<TVector<ui64>> groupIdColumnarStats = EstimateColumnStats(ctx, {groupIdPathInfos}, sumAllTableSizes);
            ui64 parts = (sumAllTableSizes + dataSizePerJob - 1) / dataSizePerJob;
            if (settings.CanFallback && hasErasure && parts > maxTasks) {
                auto message = DqFallbackErrorMessageWrap("too big table with erasure codec");
                YQL_CLOG(INFO, ProviderDq) << message;
                throw TFallbackError() << message;
            }
            parts = Min<ui64>(parts, maxTasks);
            parts = Max<ui64>(parts, 1);
            partitionTuplesArr.resize(parts);
            serializedPartitions.resize(parts);

            for (const auto& [groupId, input] : Enumerate(ytRead.Input())) {
                TMaybe<double> sample;
                auto sampleSetting = GetSetting(input.Settings().Ref(), EYtSettingType::Sample);
                if (sampleSetting) {
                    sample = FromString<double>(sampleSetting->Child(1)->Child(1)->Content());
                }
                auto& groupStats = groupIdColumnarStats[groupId];
                for (const auto& [pathId, path] : Enumerate(groupIdPathInfos[groupId])) {
                    const auto& tableInfo = *path->Table;
                    YQL_ENSURE(tableInfo.Stat, "Table has no stat.");
                    ui64 dataSize = groupStats[pathId];
                    if (sample) {
                        dataSize *=* sample;
                    }
                    maxDataSizePerJob = Max(maxDataSizePerJob, (dataSize + parts - 1) / parts);
                    ui64 rowsPerPart = (tableInfo.Stat->RecordsCount + parts - 1) / parts;
                    for (ui64 from = 0, i = 0; from < tableInfo.Stat->RecordsCount; from += rowsPerPart, i++) {
                        ui64 to = Min(from + rowsPerPart, tableInfo.Stat->RecordsCount);
                        NYT::TRichYPath path;
                        path.AddRange(NYT::TReadRange::FromRowIndices(from, to));
                        partitionTuplesArr[i].push_back({groupId, pathId, path});
                    }
                }
            }
            int i = 0;
            for (const auto& partitionTuples: partitionTuplesArr) {
                TStringStream out;
                NYson::TYsonWriter writer((IOutputStream*)&out);
                writer.OnBeginMap();
                for (const auto& partitionTuple : partitionTuples) {
                    writer.OnKeyedItem(TStringBuilder() << std::get<0>(partitionTuple) << "/" << std::get<1>(partitionTuple));
                    writer.OnRaw(NYT::NodeToYsonString(NYT::PathToNode(std::get<2>(partitionTuple))));
                }
                writer.OnEndMap();
                serializedPartitions[i++] = out.Str();
            }
        }
        return maxDataSizePerJob;
    }

    void AddMessage(TExprContext& ctx, const TString& message, bool skipIssues, bool riseError) {
        if (skipIssues && !riseError) {
            return;
        }

        TIssue issue(DqFallbackErrorMessageWrap(message));
        if (riseError) {
            YQL_CLOG(ERROR, ProviderDq) << message;
            issue.Severity = TSeverityIds::S_ERROR;
        } else {
            YQL_CLOG(INFO, ProviderDq) << message;
            issue.Severity = TSeverityIds::S_INFO;
        }
        ctx.IssueManager.RaiseIssue(issue);
    }

    void AddInfo(TExprContext& ctx, const TString& message, bool skipIssues) {
        AddMessage(ctx, message, skipIssues, false);
    }

    bool CheckPragmas(const TExprNode& node, TExprContext& ctx, bool skipIssues) override {
        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        if (TYtConfigure::Match(&node)) {
            if (node.ChildrenSize() >= 5) {
                if (node.Child(2)->Content() == "Attr" && node.Child(3)->Content() == "maxrowweight") {
                    if (FromString<NSize::TSize>(node.Child(4)->Content()).GetValue()>NSize::FromMegaBytes(128)) {
                        ytState->OnlyNativeExecution = true;
                        return false;
                    } else {
                        return true;
                    }
                }
            }

            if (node.ChildrenSize() >= 4 && node.Child(2)->Content() == "Attr") {
                auto pragma = node.Child(3)->Content();
                if (UNSUPPORTED_YT_PRAGMAS.contains(pragma)) {
                    AddInfo(ctx, TStringBuilder() << "unsupported yt pragma: " << pragma, skipIssues);
                    ytState->OnlyNativeExecution = true;
                    return false;
                }

                if (pragma == "pooltrees" && node.ChildrenSize() >= 5) {
                    auto pools = NCommon::NPrivate::GetDefaultParser<TVector<TString>>()(TString{node.Child(4)->Content()});
                    for (const auto& pool : pools) {
                        if (!POOL_TREES_WHITELIST.contains(pool)) {
                            AddInfo(ctx, TStringBuilder() << "unsupported pool tree: " << pool, skipIssues);
                            ytState->OnlyNativeExecution = true;
                            return false;
                        }
                    }
                }
            }
        }
        return true;
    }

    bool AllowExecuteInDq(const TExprNode& node, TExprContext& ctx) override {
        if (!TResOrPullBase::Match(&node)) {
            return true;
        }

        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        const auto result = TResOrPullBase(&node);
        const auto settings = ytState->Configuration->GetSettingsForNode(result.Origin().Ref());
        const auto cluster = settings->DefaultCluster.Get().GetOrElse(ytState->Gateway->GetDefaultClusterName());
        const auto staticNetworkProject = settings->StaticNetworkProject.Get(cluster);

        if (staticNetworkProject) {
            AddInfo(ctx, "unsupported yt pragma: staticnetworkproject", false);
            return false;
        }

        return true;
    }

    bool CanRead(const TExprNode& node, TExprContext& ctx, bool skipIssues) override {
        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        if (TYtConfigure::Match(&node)) {
            return CheckPragmas(node, ctx, skipIssues);
        } else if (auto maybeRead = TMaybeNode<TYtReadTable>(&node)) {
            auto cluster = maybeRead.Cast().DataSource().Cluster().StringValue();
            if (!ytState->Configuration->_EnableDq.Get(cluster).GetOrElse(true)) {
                AddMessage(ctx, TStringBuilder() << "disabled for cluster " << cluster, skipIssues, ytState->PassiveExecution);
                return false;
            }
            const auto canUseYtPartitioningApi = ytState->Configuration->_EnableYtPartitioning.Get(cluster).GetOrElse(false);
            const auto enableDynamicStoreRead = ytState->Configuration->EnableDynamicStoreReadInDQ.Get().GetOrElse(false);
            ui64 chunksCount = 0ull;
            for (auto section: maybeRead.Cast().Input()) {
                if (HasSettingsExcept(section.Settings().Ref(), DqReadSupportedSettings) || HasNonEmptyKeyFilter(section)) {
                    TStringBuilder info;
                    info << "unsupported path settings: ";
                    if (section.Settings().Size() > 0) {
                        for (auto& setting : section.Settings().Ref().Children()) {
                            if (setting->ChildrenSize() != 0) {
                                info << setting->Child(0)->Content() << ",";
                            }
                        }
                    }
                    AddMessage(ctx, info, skipIssues, ytState->PassiveExecution);
                    return false;
                }
                for (auto path: section.Paths()) {
                    if (!path.Table().Maybe<TYtTable>()) {
                        AddMessage(ctx, "non-table path", skipIssues, ytState->PassiveExecution);
                        return false;
                    } else {
                        auto pathInfo = TYtPathInfo(path);
                        auto tableInfo = pathInfo.Table;
                        auto epoch = TEpochInfo::Parse(path.Table().Maybe<TYtTable>().CommitEpoch().Ref());
                        if (!tableInfo->Stat) {
                            AddMessage(ctx, "table without statistics", skipIssues, ytState->PassiveExecution);
                            return false;
                        } else if (!tableInfo->RowSpec) {
                            AddMessage(ctx, "table without row spec", skipIssues, ytState->PassiveExecution);
                            return false;
                        } else if (!tableInfo->Meta) {
                            AddMessage(ctx, "table without meta", skipIssues, ytState->PassiveExecution);
                            return false;
                        } else if (tableInfo->IsAnonymous) {
                            AddMessage(ctx, "anonymous table", skipIssues, ytState->PassiveExecution);
                            return false;
                        } else if ((!epoch.Empty() && *epoch.Get() > 0)) {
                            AddMessage(ctx, "table with non-empty epoch", skipIssues, ytState->PassiveExecution);
                            return false;
                        } else if (NYql::HasSetting(tableInfo->Settings.Ref(), EYtSettingType::WithQB)) {
                            AddMessage(ctx, "table with QB2 premapper", skipIssues, ytState->PassiveExecution);
                            return false;
                        } else if (pathInfo.Ranges && !canUseYtPartitioningApi) {
                            AddMessage(ctx, "table with ranges", skipIssues, ytState->PassiveExecution);
                            return false;
                        } else if (pathInfo.QLFilter && !canUseYtPartitioningApi) {
                            AddMessage(ctx, "table with QLFilter", skipIssues, ytState->PassiveExecution);
                            return false;
                        } else if (tableInfo->Meta->IsDynamic && !canUseYtPartitioningApi) {
                            AddMessage(ctx, "dynamic table", skipIssues, ytState->PassiveExecution);
                            return false;
                        } else if (tableInfo->Meta->IsDynamic && tableInfo->Meta->Attrs.contains("enable_dynamic_store_read") && !enableDynamicStoreRead) {
                            AddMessage(ctx, "dynamic store read", skipIssues, ytState->PassiveExecution);
                            return false;
                        } else if (tableInfo->Meta->HasRLS) {
                            AddMessage(ctx, "rls table", skipIssues, ytState->PassiveExecution);
                            return false;
                        }

                        chunksCount += tableInfo->Stat->ChunkCount;
                    }
                }
            }
            if (auto maxChunks = ytState->Configuration->MaxChunksForDqRead.Get().GetOrElse(DEFAULT_MAX_CHUNKS_FOR_DQ_READ); chunksCount > maxChunks) {
                AddMessage(ctx,  TStringBuilder() << "table with too many chunks: " << chunksCount << " > " << maxChunks, skipIssues, ytState->PassiveExecution);
                return false;
            }
            return true;
        }
        AddInfo(ctx, TStringBuilder() << "unsupported callable: " << node.Content(), skipIssues);
        return false;
    }

    bool CanBlockRead(const NNodes::TExprBase& node, TExprContext& ctx, TTypeAnnotationContext&) override {
        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        auto wrap = node.Cast<TDqReadWideWrap>();
        auto maybeRead = wrap.Input().Maybe<TYtReadTable>();
        if (!maybeRead) {
            return false;
        }

        if (!ytState->Configuration->UseRPCReaderInDQ.Get(maybeRead.Cast().DataSource().Cluster().StringValue()).GetOrElse(DEFAULT_USE_RPC_READER_IN_DQ)) {
            return false;
        }

        auto supportedTypes = ytState->Configuration->BlockReaderSupportedTypes.Get(maybeRead.Cast().DataSource().Cluster().StringValue()).GetOrElse(DEFAULT_BLOCK_READER_SUPPORTED_TYPES);
        auto supportedDataTypes = ytState->Configuration->BlockReaderSupportedDataTypes.Get(maybeRead.Cast().DataSource().Cluster().StringValue()).GetOrElse(DEFAULT_BLOCK_READER_SUPPORTED_DATA_TYPES);
        const auto structType = GetSeqItemType(maybeRead.Raw()->GetTypeAnn()->Cast<TTupleExprType>()->GetItems().back())->Cast<TStructExprType>();
        if (!CheckBlockReaderSupportedTypes(supportedTypes, supportedDataTypes, structType, ctx, ctx.GetPosition(node.Pos()))) {
            return false;
        }

        TVector<const TTypeAnnotationNode*> subTypeAnn(Reserve(structType->GetItems().size()));
        for (const auto& type: structType->GetItems()) {
            subTypeAnn.emplace_back(type->GetItemType());
        }

        if (!ytState->Types->ArrowResolver) {
            BlockReaderAddInfo(ctx, ctx.GetPosition(node.Pos()), "no arrow resolver provided");
            return false;
        }

        if (ytState->Types->ArrowResolver->AreTypesSupported(ctx.GetPosition(node.Pos()), subTypeAnn, ctx) != IArrowResolver::EStatus::OK) {
            BlockReaderAddInfo(ctx, ctx.GetPosition(node.Pos()), "arrow resolver don't support these types");
            return false;
        }

        const TYtSectionList& sectionList = wrap.Input().Cast<TYtReadTable>().Input();
        for (size_t i = 0; i < sectionList.Size(); ++i) {
            auto section = sectionList.Item(i);
            auto paths = section.Paths();
            for (const auto& path : section.Paths()) {
                auto rowSpec = TYtTableBaseInfo::GetRowSpec(path.Table());
                if (!rowSpec) {
                    BlockReaderAddInfo(ctx, ctx.GetPosition(node.Pos()), "table without rowspec");
                    return false;
                }

                if (rowSpec->GetNativeYtTypeFlags() & NTCF_JSON) {
                    BlockReaderAddInfo(ctx, ctx.GetPosition(node.Pos()), "native json is not supported yet by arrow encoder at YT side");
                    return false;
                }

                if (!IsYtTableSuitableForArrowInput(path.Table(), [&ctx, &node](const TString& msg) {
                    BlockReaderAddInfo(ctx, ctx.GetPosition(node.Pos()), msg);
                })) {
                    return false;
                }
            }
            if (!NYql::GetSettingAsColumnList(section.Settings().Ref(), EYtSettingType::SysColumns).empty()) {
                BlockReaderAddInfo(ctx, ctx.GetPosition(node.Pos()), "system column");
                return false;
            }
        }
        return true;
    }

    TMaybe<TOptimizerStatistics> ReadStatistics(const TExprNode::TPtr& read, TExprContext& ctx) override {
        Y_UNUSED(ctx);
        TOptimizerStatistics stat;
        if (auto maybeRead = TMaybeNode<TYtReadTable>(read)) {
            auto input = maybeRead.Cast().Input();
            for (auto section: input) {
                for (const auto& path: section.Paths()) {
                    auto pathInfo = MakeIntrusive<TYtPathInfo>(path);
                    auto tableInfo = pathInfo->Table;
                    YQL_ENSURE(tableInfo);

                    if (tableInfo->Stat) {
                        stat.Nrows += tableInfo->Stat->RecordsCount;
                    }
                    if (pathInfo->Columns && pathInfo->Columns->GetColumns()) {
                        stat.Ncols += pathInfo->Columns->GetColumns()->size();
                    }
                }
            }
        }
        stat.Cost = stat.Nrows * std::max(stat.Ncols, 1);
        return stat;
    }

    TMaybe<ui64> EstimateReadSize(ui64 dataSizePerJob, ui32 maxTasksPerStage, const TVector<const TExprNode*>& nodes, TExprContext& ctx) override {
        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        TVector<bool> hasErasurePerNode;
        hasErasurePerNode.reserve(nodes.size());
        TVector<ui64> dataSizes(nodes.size());
        THashMap<TString, TVector<std::pair<const TExprNode*, bool>>> clusterToNodesAndErasure;
        THashMap<TString, TVector<TVector<TYtPathInfo::TPtr>>> clusterToGroups;
        const auto maxChunks = ytState->Configuration->MaxChunksForDqRead.Get().GetOrElse(DEFAULT_MAX_CHUNKS_FOR_DQ_READ);
        ui64 chunksCount = 0u;

        for (const auto &node_: nodes) {
            if (auto maybeRead = TMaybeNode<TYtReadTable>(node_)) {

                bool hasErasure = false;
                auto cluster = maybeRead.Cast().DataSource().Cluster().StringValue();
                auto& groupIdPathInfo = clusterToGroups[cluster];

                const auto canUseYtPartitioningApi = ytState->Configuration->_EnableYtPartitioning.Get(cluster).GetOrElse(false);
                const auto enableDynamicStoreRead = ytState->Configuration->EnableDynamicStoreReadInDQ.Get().GetOrElse(false);

                auto input = maybeRead.Cast().Input();
                for (auto section: input) {
                    groupIdPathInfo.emplace_back();
                    for (const auto& path: section.Paths()) {
                        auto pathInfo = MakeIntrusive<TYtPathInfo>(path);
                        auto tableInfo = pathInfo->Table;

                        YQL_ENSURE(tableInfo);

                        if (pathInfo->Ranges && !canUseYtPartitioningApi) {
                            AddErrorWrap(ctx, node_->Pos(), "table with ranges");
                            return Nothing();
                        } else if (pathInfo->QLFilter && !canUseYtPartitioningApi) {
                            AddErrorWrap(ctx, node_->Pos(), "table with QLFilter");
                            return Nothing();
                        } else if (tableInfo->Meta->IsDynamic && !canUseYtPartitioningApi) {
                            AddErrorWrap(ctx, node_->Pos(), "dynamic table");
                            return Nothing();
                        } else if (tableInfo->Meta->IsDynamic && tableInfo->Meta->Attrs.contains("enable_dynamic_store_read") && !enableDynamicStoreRead) {
                            AddErrorWrap(ctx, node_->Pos(), "dynamic store read");
                            return Nothing();
                        } else if (tableInfo->Meta->HasRLS) {
                            AddErrorWrap(ctx, node_->Pos(), "rls table");
                            return Nothing();
                        } else { //
                            if (tableInfo->Meta->Attrs.Value("erasure_codec", "none") != "none") {
                                hasErasure = true;
                            }
                            if (tableInfo->Stat) {
                                chunksCount += tableInfo->Stat->ChunkCount;
                                if (chunksCount > maxChunks) {
                                    AddErrorWrap(ctx, node_->Pos(),  TStringBuilder() << "table with too many chunks: " << chunksCount << " > " << maxChunks);
                                    return Nothing();
                                }
                            }
                        }
                        groupIdPathInfo.back().emplace_back(pathInfo);
                    }
                }
                clusterToNodesAndErasure[cluster].push_back({node_, hasErasure});
            } else {
                AddErrorWrap(ctx, node_->Pos(), TStringBuilder() << "unsupported callable: " << node_->Content());
                return Nothing();
            }
        }
        ui64 dataSize = 0;
        for (auto& [cluster, info]: clusterToNodesAndErasure) {
            auto res = EstimateColumnStats(ctx, clusterToGroups[cluster], dataSize);
            // TODO(aneporada): set ErasureCodecCpuForDq in configs and/or take ErasureCodecCpu as a default
            auto codecCpu = ytState->Configuration->ErasureCodecCpuForDq.Get(cluster);
            if (!codecCpu) {
                continue;
            }
            size_t idx = 0;
            const ui64 effectiveDataSizePerJob = Max(ui64(dataSizePerJob / *codecCpu), 10_KB);
            for (auto& [node, hasErasure]: info) {
                if (!hasErasure) {
                    ++idx;
                    continue;
                }
                ui64 readSize = std::accumulate(res[idx].begin(), res[idx].end(), 0ull);
                ++idx;
                const ui64 parts = (readSize + effectiveDataSizePerJob - 1) / effectiveDataSizePerJob;
                if (parts > maxTasksPerStage) {
                    AddErrorWrap(ctx, node->Pos(), "too big table with erasure codec");
                    return Nothing();
                }
            }
        }
        return dataSize;
    }

    void AddErrorWrap(TExprContext& ctx, const NYql::TPositionHandle& where, const TString& cause) {
        ctx.AddError(YqlIssue(ctx.GetPosition(where), TIssuesIds::DQ_OPTIMIZE_ERROR, DqFallbackErrorMessageWrap(cause)));
    }

    TExprNode::TPtr WrapRead(const TExprNode::TPtr& read, TExprContext& ctx, const TWrapReadSettings&) override {
        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        if (auto maybeYtReadTable = TMaybeNode<TYtReadTable>(read)) {
            const auto cluster = maybeYtReadTable.Cast().DataSource().Cluster().StringValue();
            if (!ytState->Configuration->_EnableDq.Get(cluster).GetOrElse(true)) {
                AddErrorWrap(ctx, read->Pos(), TStringBuilder() << "disabled for cluster " << cluster);
                return nullptr;
            }
            TMaybeNode<TCoSecureParam> secParams;
            if (ytState->ResolveClusterToken(cluster)) {
                secParams = Build<TCoSecureParam>(ctx, read->Pos()).Name().Build(TString("cluster:default_").append(cluster)).Done();
            }
            return Build<TDqReadWrap>(ctx, read->Pos())
                .Input(maybeYtReadTable.Cast())
                .Flags().Build()
                .Token(secParams)
                .Done().Ptr();
        }
        return read;
    }

    TExprNode::TPtr RecaptureWrite(const TExprNode::TPtr& write, TExprContext& ctx) override {
        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        if (auto maybeWrite = TMaybeNode<TYtWriteTable>(write)) {
            if (ytState->Configuration->_EnableYtDqProcessWriteConstraints.Get().GetOrElse(DEFAULT_ENABLE_DQ_WRITE_CONSTRAINTS)) {
                const auto cluster = maybeWrite.Cast().DataSink().Cluster().StringValue();
                if (!ytState->Configuration->_EnableDq.Get(cluster).GetOrElse(true)) {
                    AddErrorWrap(ctx, write->Pos(), TStringBuilder() << "disabled for cluster " << cluster);
                    return nullptr;
                }
                const auto& content = maybeWrite.Cast().Content();
                const auto& clearContent = SkipCallables(content.Ref(), {TCoSort::CallableName(), TCoTopSort::CallableName(), TCoAssumeSorted::CallableName(), TCoAssumeConstraints::CallableName()});
                if (TMaybeNode<TCoRight>(&clearContent).Input().Maybe<TYtMaterialize>()) {
                    return write;
                }
                TExprNode::TPtr newContent;
                const auto materializeWorld = ctx.NewWorld(write->Pos()); // TODO: maybeWrite.Cast().World()
                if (content.Maybe<TCoAssumeSorted>()) {
                    // Duplicate AssumeSorted before YtMaterialize, because DQ cannot keep sort and so optimizes AssumeSorted as complete Sort
                    // Before: YtWrite -> AssumeSorted -> ...
                    // After: YtWrite -> AssumeConstraints -> YtMaterialize -> AssumeSorted -> ...
                    newContent = Build<TCoRight>(ctx, content.Pos())
                        .Input<TYtMaterialize>()
                            .World(materializeWorld)
                            .DataSink(maybeWrite.Cast().DataSink())
                            .Input(content)
                            .Settings()
                                .Add()
                                    .Name().Value(ToString(EYtSettingType::Transparent), TNodeFlags::Default).Build()
                                .Build()
                                .Add()
                                    .Name().Value(ToString(EYtSettingType::PruneUnusedColumns), TNodeFlags::Default).Build()
                                .Build()
                            .Build()
                        .Build()
                        .Done().Ptr();
                } else if (content.Raw()->IsCallable({TCoSort::CallableName(), TCoTopSort::CallableName()}) && !content.Raw()->GetConstraint<TSortedConstraintNode>()) {
                    // For Sorts by non members lambdas do it on YT side because of aux columns
                    // Before: YtWrite -> Sort/TopSort -> ...
                    // After: YtWrite -> Sort/TopSort -> YtMaterialize -> ...
                    TExprNode::TPtr materialize = Build<TCoRight>(ctx, content.Pos())
                        .Input<TYtMaterialize>()
                            .World(materializeWorld)
                            .DataSink(maybeWrite.Cast().DataSink())
                            .Input(content.Cast<TCoInputBase>().Input())
                            .Settings()
                                .Add()
                                    .Name().Value(ToString(EYtSettingType::Transparent), TNodeFlags::Default).Build()
                                .Build()
                                .Add()
                                    .Name().Value(ToString(EYtSettingType::PruneUnusedColumns), TNodeFlags::Default).Build()
                                .Build()
                            .Build()
                        .Build()
                        .Done().Ptr();
                    newContent = ctx.ChangeChild(content.Ref(), TCoInputBase::idx_Input, std::move(materialize));
                } else {
                    // Materialize dq graph to yt table before YtWrite:
                    // Before: YtWrite -> Some callables ...
                    // After: YtWrite -> YtMaterialize -> Some callables ...
                    newContent = Build<TCoRight>(ctx, content.Pos())
                        .Input<TYtMaterialize>()
                            .World(materializeWorld)
                            .DataSink(maybeWrite.Cast().DataSink())
                            .Input(content)
                            .Settings()
                                .Add()
                                    .Name().Value(ToString(EYtSettingType::Transparent), TNodeFlags::Default).Build()
                                .Build()
                                .Add()
                                    .Name().Value(ToString(EYtSettingType::PruneUnusedColumns), TNodeFlags::Default).Build()
                                .Build()
                            .Build()
                        .Build()
                        .Done().Ptr();
                }
                auto constraintSet = content.Raw()->GetConstraintSet();
                constraintSet.FilterConstraints([](const std::string_view& name) {
                    return name == TSortedConstraintNode::Name()
                        || name == TUniqueConstraintNode::Name()
                        || name == TDistinctConstraintNode::Name();
                });
                if (constraintSet) {
                    newContent = Build<TCoAssumeConstraints>(ctx, content.Pos())
                        .Input(newContent)
                        .Value()
                            .Value(NYT::NodeToYsonString(constraintSet.ToYson(), NYson::EYsonFormat::Text), TNodeFlags::MultilineContent)
                        .Build()
                        .Done().Ptr();
                }
                return Build<TYtWriteTable>(ctx, write->Pos())
                    .InitFrom(maybeWrite.Cast())
                    .Content(newContent)
                    .Done().Ptr();
            }
        }
        return write;
    }

    void FillLookupSourceSettings(const TExprNode& node, ::google::protobuf::Any& settings, TString& sourceType) override {
        const TDqLookupSourceWrap wrap(&node);
        auto table = wrap.Input().Cast<TYtTable>();
        TYtTableBaseInfo::TPtr tableInfo{TYtTableBaseInfo::Parse(table)};
        auto codecSpec = tableInfo->GetCodecSpecNode({});
        TString rowSpec = NodeToYsonString(codecSpec, NYT::NYson::EYsonFormat::Text);

        NYt::NSource::TLookupSource source;
        source.SetCluster(table.Cluster().StringValue());
        source.SetTable(table.Name().StringValue());
        source.SetRowSpec(rowSpec);
        YQL_CLOG(INFO, ProviderYt)
            << "Filling lookup source settings"
            << ": cluster: " << source.cluster()
            << ", table: " << source.table()
            << ", RowSpec: " << rowSpec
        ;
        settings.PackFrom(source);
        sourceType = "yt";
    }

    TMaybe<bool> CanWrite(const TExprNode& node, TExprContext& ctx) override {
        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        if (auto maybeWrite = TMaybeNode<TYtWriteTable>(&node)) {
            auto cluster = TString{maybeWrite.Cast().DataSink().Cluster().Value()};
            auto tableName = TString{TYtTableInfo::GetTableLabel(maybeWrite.Cast().Table())};
            auto epoch = TEpochInfo::Parse(maybeWrite.Cast().Table().CommitEpoch().Ref());

            auto tableDesc = ytState->TablesData->GetTable(cluster, tableName, epoch);

            if (!ytState->Configuration->_EnableDq.Get(cluster).GetOrElse(true)) {
                AddInfo(ctx, TStringBuilder() << "disabled for cluster " << cluster, false);
                return false;
            }

            if (!tableDesc.Meta) {
                AddInfo(ctx, "write to table without meta", false);
                return false;
            }
            if (tableDesc.Meta->IsDynamic) {
                AddInfo(ctx, "write to dynamic table", false);
                return false;
            }

            if (!ytState->Configuration->_EnableYtDqProcessWriteConstraints.Get().GetOrElse(DEFAULT_ENABLE_DQ_WRITE_CONSTRAINTS)) {
                const auto content = maybeWrite.Cast().Content().Raw();
                if (const auto sorted = content->GetConstraint<TSortedConstraintNode>()) {
                    if (const auto distinct = content->GetConstraint<TDistinctConstraintNode>()) {
                        if (distinct->IsOrderBy(*sorted)) {
                            AddInfo(ctx, "unsupported write of unique data", false);
                            return false;
                        }
                    }
                    if (!content->IsCallable({"Sort", "TopSort", "AssumeSorted"})) {
                        AddInfo(ctx, "unsupported write of sorted data", false);
                        return false;
                    }
                }
            }
            return true;
        }
        if (auto maybeMaterialize = TMaybeNode<TYtMaterialize>(&node)) {
            auto cluster = TString{maybeMaterialize.Cast().DataSink().Cluster().Value()};

            if (!ytState->Configuration->_EnableDq.Get(cluster).GetOrElse(true)) {
                AddInfo(ctx, TStringBuilder() << "disabled for cluster " << cluster, false);
                return false;
            }

            const auto contentRaw = maybeMaterialize.Cast().Input().Raw();
            if (contentRaw->IsCallable({TCoSort::CallableName(), TCoTopSort::CallableName(), TCoAssumeSorted::CallableName()})
                || contentRaw->GetConstraint<TSortedConstraintNode>()
                || contentRaw->GetConstraint<TDistinctConstraintNode>()
                || contentRaw->GetConstraint<TUniqueConstraintNode>()) {
                AddInfo(ctx, "unsupported materialize of sorted/unique data", false);
                return false;
            }

            return true;
        }

        return Nothing();
    }

    void RegisterMkqlCompiler(NCommon::TMkqlCallableCompilerBase& compiler) override {
        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        RegisterDqYtMkqlCompilers(compiler, ytState);
        ytState->Gateway->RegisterMkqlCompiler(compiler);
    }

    bool CanFallback() override {
        return true;
    }

    void Annotate(const TExprNode& node, THashMap<TString, TString>& params) override {
        if (!node.IsCallable("YtDqWideWrite")) {
            return;
        }

        YQL_ENSURE(!params.contains("yt.write"), "Duplicate 'yt.write' graph parameter");

        TString server;
        TString tx;
        TString token;

        for (const auto& setting: node.Child(1)->Children()) {
            if (setting->ChildrenSize() != 2) {
                continue;
            }

            if (setting->Child(0)->IsAtom("server")) {
                server = setting->Child(1)->Content();
            } else if (setting->Child(0)->IsAtom("tx")) {
                tx = setting->Child(1)->Content();
            } else if (setting->Child(0)->IsAtom("secureParams")) {
                if (setting->ChildrenSize() > 1) {
                    TCoSecureParam secure(setting->Child(1));
                    token = secure.Name().StringValue();
                }
            }
        }
        YQL_ENSURE(server, "YtDqWideWrite: server parameter is expected");
        YQL_ENSURE(tx, "YtDqWideWrite: tx parameter is expected");

        auto param = NYT::TNode()("root_tx", tx)("server", server)("token", token);
        auto serialized = NYT::NodeToYsonString(param);
        params["yt.write"] = serialized;
        YQL_CLOG(INFO, ProviderYt) << "DQ annotate: adding yt.write=" << serialized;
    }

    bool PrepareFullResultTableParams(const TExprNode& root, TExprContext& ctx, THashMap<TString, TString>& params, THashMap<TString, TString>& secureParams, const TMaybe<TColumnOrder>& order) override {
        const auto resOrPull = TResOrPullBase(&root);

        if (FromString<bool>(resOrPull.Discard().Value())) {
            return false;
        }

        auto input = resOrPull.Input().Ptr();
        std::set<std::string_view> usedClusters;
        VisitExpr(*input, [&usedClusters](const TExprNode& node) {
            if (auto ds = TMaybeNode<TYtDSource>(&node)) {
                usedClusters.insert(ds.Cast().Cluster().Value());
                return false;
            }
            if (auto ds = TMaybeNode<TYtDSink>(&node)) {
                usedClusters.insert(ds.Cast().Cluster().Value());
                return false;
            }
            return true;
        });
        // Provider-wide configuration does not identify a cluster for the result table.
        usedClusters.erase(NCommon::ALL_CLUSTERS);

        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        TString cluster;
        if (usedClusters.empty()) {
            cluster = ytState->Configuration->DefaultCluster.Get().GetOrElse(ytState->Gateway->GetDefaultClusterName());
        } else {
            cluster = TString{*usedClusters.begin()};
        }

        const auto type = GetSequenceItemType(input->Pos(), input->GetTypeAnn(), false, ctx);

        YQL_ENSURE(type);
        TYtOutTableInfo outTableInfo(type->Cast<TStructExprType>(), GetNativeYtTypeCompatibility(cluster, *ytState->Configuration), order);

        const auto config = ytState->Configuration->GetSettingsForNode(resOrPull.Origin().Ref());
        const auto res = ytState->Gateway->PrepareFullResultTable(
            IYtGateway::TFullResultTableOptions(ytState->SessionId)
                .Cluster(cluster)
                .Config(config)
                .OutTable(outTableInfo)
        );
        if (!res.Success()) {
            YQL_CLOG(WARN, ProviderYt) << "Failed to prepare full result table: " << res.Issues().ToString();
            return false;
        }

        auto param = NYT::TNode()("cluster", cluster)("server", res.Server)("path", res.Path)("refName", res.RefName)("codecSpec", res.CodecSpec)("tableAttrs", res.TableAttrs);
        const auto useRpcWriter = config->UseRPCWriterInDQ.Get(cluster);
        const auto writerTimeout = config->DQRPCWriterTimeout.Get(cluster);
        if (useRpcWriter || writerTimeout) {
            const auto dqWriterOptions = NDqs::MakeDqWriterOptions(useRpcWriter.GetOrElse(DEFAULT_USE_RPC_WRITER_IN_DQ), writerTimeout);
            param("writer_options", NYT::NodeToYsonString(dqWriterOptions));
        }
        if (res.RootTransactionId) {
            param("root_tx", *res.RootTransactionId);
            if (res.ExternalTransactionId) {
                param("external_tx", *res.ExternalTransactionId);
            }
        } else if (auto externalTx = ytState->Configuration->ExternalTx.Get(cluster).GetOrElse(TGUID())) {
            param("external_tx", GetGuidAsString(externalTx));
        }
        TString tokenName;
        if (auto token = ytState->ResolveClusterToken(cluster)) {
            tokenName = TString("cluster:default_").append(cluster);
            if (!secureParams.contains(tokenName)) {
                secureParams[tokenName] = *token;
            }
        }
        param("token", tokenName);

        const auto strParam = NYT::NodeToYsonString(param);
        params["yt.full_result_table"] = strParam;
        YQL_CLOG(INFO, ProviderYt) << "DQ prepare full result table params: adding yt.full_result_table=" << strParam;
        return true;
    }

    void WriteFullResultTableRef(NYson::TYsonWriter& writer, const TVector<TString>& columns, const THashMap<TString, TString>& graphParams) override {
        auto p = graphParams.FindPtr("yt.full_result_table");
        YQL_ENSURE(p, "Expected 'yt.full_result_table' parameter");
        auto param = NYT::NodeFromYsonString(*p);
        const auto cluster = param["cluster"];
        YQL_ENSURE(cluster.IsString(), "Expected 'cluster' sub-parameter");
        const auto refName = param["refName"];
        YQL_ENSURE(refName.IsString(), "Expected 'refName' sub-parameter");
        NYql::WriteTableReference(writer, YtProviderName, cluster.AsString(), refName.AsString(), true, columns);
    }

    virtual void ConfigurePeepholePipeline(bool beforeDqTransforms, const THashMap<TString, TString>& providerParams, TTransformationPipeline* pipeline) override {
        if (!beforeDqTransforms) {
            return;
        }

        auto state = TYtState::TPtr(State_);
        pipeline->Add(CreateFunctorTransformer([state](TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) {
            return OptimizeExpr(input, output, [&](const TExprNode::TPtr& node, TExprContext& ctx) -> TExprNode::TPtr {
                if (TYtReadTable::Match(node.Get()) && !node->Head().IsWorld()) {
                    YQL_CLOG(INFO, ProviderYt) << "Peephole-YtTrimWorld";
                    return ctx.ChangeChild(*node, 0, ctx.NewWorld(node->Pos()));
                }
                return node;
            }, ctx, TOptimizeExprSettings{state->Types});
        }), "YtTrimWorld", TIssuesIds::DEFAULT_ERROR);

        pipeline->Add(CreateSinglePassFunctorTransformer([state, providerParams](TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) {
            output = input;
            auto status = SubstTables(output, state, false, ctx);
            if (status.Level != IGraphTransformer::TStatus::Error && input != output) {
                YQL_CLOG(INFO, ProviderYt) << "Peephole-YtSubstTables";
            }
            return status;
        }), "YtSubstTables", TIssuesIds::DEFAULT_ERROR);

        pipeline->Add(CreateYtPeepholeTransformer(TYtState::TPtr(State_), providerParams), "YtPeepHole", TIssuesIds::DEFAULT_ERROR);
    }

    static TString DqFallbackErrorMessageWrap(const TString& message) {
        return "DQ cannot execute the query. Cause: " + message;
    }

    virtual void NotifyDqTimeout() override {
        auto ytState = State_.lock();
        YQL_ENSURE(ytState);

        ytState->IsDqTimeout = true;
    }

private:
    TYtState::TWeakPtr State_;
};

THolder<IDqIntegration> CreateYtDqIntegration(TYtState::TWeakPtr state) {
    YQL_ENSURE(!state.expired());
    return MakeHolder<TYtDqIntegration>(state);
}

}
