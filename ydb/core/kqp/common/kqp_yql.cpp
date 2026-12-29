#include "kqp_yql.h"

#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/dq_integration/yql_dq_integration.h>

#include <util/memory/pool.h>

#include <optional>

namespace NYql {

using namespace NKikimr;
//using namespace NKikimr::NKqp;
using namespace NNodes;

static EPhysicalQueryType GetPhysicalQueryType(const TStringBuf& value) {
    if (value == "data_query") {
        return EPhysicalQueryType::Data;
    } else if (value == "scan_query") {
        return EPhysicalQueryType::Scan;
    } else if (value == "query") {
        return EPhysicalQueryType::GenericQuery;
    } else if (value == "script") {
        return EPhysicalQueryType::GenericScript;
    } else {
        YQL_ENSURE(false, "Unknown physical query type: " << value);
    }
}

static TStringBuf PhysicalQueryTypeToString(EPhysicalQueryType type) {
    switch (type) {
        case EPhysicalQueryType::Unspecified:
            break;
        case EPhysicalQueryType::Data:
            return "data_query";
        case EPhysicalQueryType::Scan:
            return "scan_query";
        case EPhysicalQueryType::GenericQuery:
            return "query";
        case EPhysicalQueryType::GenericScript:
            return "script";
    }

    YQL_ENSURE(false, "Unexpected physical query type: " << type);
}

TKqpPhyQuerySettings TKqpPhyQuerySettings::Parse(const TKqpPhysicalQuery& node) {
    TKqpPhyQuerySettings settings;

    for (const auto& tuple : node.Settings()) {
        auto name = tuple.Name().Value();
        if (name == TypeSettingName) {
            YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
            settings.Type = GetPhysicalQueryType(tuple.Value().Cast<TCoAtom>().Value());
        }
    }

    return settings;
}

NNodes::TCoNameValueTupleList TKqpPhyQuerySettings::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> settings;

    if (Type) {
        settings.push_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(TypeSettingName)
            .Value<TCoAtom>().Build(PhysicalQueryTypeToString(*Type))
            .Done());
    }

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(settings)
        .Done();
}

static EPhysicalTxType GetPhysicalTxType(const TStringBuf& value) {
    if (value == "compute") {
        return EPhysicalTxType::Compute;
    } else if (value == "data") {
        return EPhysicalTxType::Data;
    } else if (value == "scan") {
        return EPhysicalTxType::Scan;
    } else if (value == "generic") {
        return EPhysicalTxType::Generic;
    } else {
        YQL_ENSURE(false, "Unknown physical tx type: " << value);
    }
}

static TStringBuf PhysicalTxTypeToString(EPhysicalTxType type) {
    switch (type) {
        case EPhysicalTxType::Unspecified:
            break;
        case EPhysicalTxType::Compute:
            return "compute";
        case EPhysicalTxType::Data:
            return "data";
        case EPhysicalTxType::Scan:
            return "scan";
        case EPhysicalTxType::Generic:
            return "generic";
    }

    YQL_ENSURE(false, "Unexpected physical tx type: " << type);
}

TMaybeNode<TKqpTableTruncateSettings> GetTableTruncateSettings(const TKqpPhysicalTx& tx) {
    for (const auto& stage : tx.Stages()) {
        if (const auto outputs = stage.Outputs()) {
            for (const auto& output : outputs.Cast()) {
                if (const auto sink = output.Maybe<TDqSink>()) {
                    if (const auto settings = sink.Cast().Settings().Maybe<TKqpTableTruncateSettings>()) {
                        return settings;
                    }
                }
            }
        }
    }
    return {};
}

TKqpPhyTxSettings TKqpPhyTxSettings::Parse(const TKqpPhysicalTx& node) {
    TKqpPhyTxSettings settings;

    for (const auto& tuple : node.Settings()) {
        auto name = tuple.Name().Value();
        if (name == TypeSettingName) {
            YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
            settings.Type = GetPhysicalTxType(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == WithEffectsSettingName) {
            settings.WithEffects = true;
        }
    }

    return settings;
}

NNodes::TCoNameValueTupleList TKqpPhyTxSettings::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> settings;
    settings.reserve(2);

    if (Type) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(TypeSettingName)
            .Value<TCoAtom>().Build(PhysicalTxTypeToString(*Type))
            .Done());
    }

    if (WithEffects) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(WithEffectsSettingName)
            .Done());
    }

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(settings)
        .Done();
}

namespace {

TKqpReadTableSettings ParseInternal(const TCoNameValueTupleList& node) {
    TKqpReadTableSettings settings;

    for (const auto& tuple : node) {
        TStringBuf name = tuple.Name().Value();

        if (name == TKqpReadTableSettings::SkipNullKeysSettingName) {
            YQL_ENSURE(tuple.Value().Maybe<TCoAtomList>());
            for (const auto& key : tuple.Value().Cast<TCoAtomList>()) {
                settings.SkipNullKeys.emplace_back(TString(key.Value()));
            }
        } else if (name == TKqpReadTableSettings::ItemsLimitSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.ItemsLimit = tuple.Value().Cast().Ptr();
        } else if (name == TKqpReadTableSettings::ReverseSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 1);
            settings.SetSorting(ERequestSorting::DESC);
        } else if (name == TKqpReadTableSettings::SortedSettingName) {
            if (settings.GetSorting() == ERequestSorting::NONE) {
                settings.SetSorting(ERequestSorting::ASC);
            }
        } else if (name == TKqpReadTableSettings::RequireSortedReadSettingName) {
            settings.RequireSortedRead = true;
        } else if (name == TKqpReadTableSettings::SequentialSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 2);
            settings.SequentialInFlight = FromString<ui64>(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == TKqpReadTableSettings::ForcePrimaryName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 1);
            settings.ForcePrimary = true;
        } else if (name == TKqpReadTableSettings::GroupByFieldNames) {
        } else if (name == TKqpReadTableSettings::TabletIdName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 2);
            settings.TabletId = FromString<ui64>(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == TKqpReadTableSettings::PointPrefixLenSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 2);
            settings.PointPrefixLen = FromString<ui64>(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == TKqpReadTableSettings::IndexSelectionDebugInfoSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 2);
            auto lv = tuple.Value().Cast<TCoNameValueTupleList>();
            for(const auto& kv: lv) {
                settings.IndexSelectionInfo.emplace(kv.Name().Value(), kv.Value().Cast<TCoAtom>().Value());
            }
        } else if (name == TKqpReadTableSettings::SamplingRateSettingName) {
            if (!settings.Sampling) {
                settings.Sampling.ConstructInPlace();
            }
            settings.Sampling->Rate = FromString<double>(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == TKqpReadTableSettings::SamplingSeedSettingName) {
            if (!settings.Sampling) {
                settings.Sampling.ConstructInPlace();
            }
            settings.Sampling->Seed = FromString<ui64>(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == TKqpReadTableSettings::SamplingMemtableStrideSettingName) {
            if (!settings.Sampling) {
                settings.Sampling.ConstructInPlace();
            }
            settings.Sampling->MemtableStride = FromString<ui32>(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == TKqpReadTableSettings::VectorTopKColumnSettingName) {
            YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
            settings.VectorTopKColumn = tuple.Value().Cast<TCoAtom>().Value();
        } else if (name == TKqpReadTableSettings::VectorTopKMetricSettingName) {
            YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
            settings.VectorTopKMetric = tuple.Value().Cast<TCoAtom>().Value();
        } else if (name == TKqpReadTableSettings::VectorTopKTargetSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.VectorTopKTarget = tuple.Value().Cast().Ptr();
        } else if (name == TKqpReadTableSettings::VectorTopKLimitSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.VectorTopKLimit = tuple.Value().Cast().Ptr();
        } else {
            YQL_ENSURE(false, "Unknown KqpReadTable setting name '" << name << "'");
        }
    }

    return settings;
}

} // anonymous namespace end

TKqpReadTableFullTextIndexSettings TKqpReadTableFullTextIndexSettings::Parse(const NNodes::TCoNameValueTupleList& node) {

    TKqpReadTableFullTextIndexSettings settings;

    for (const auto& tuple : node) {
        TStringBuf name = tuple.Name().Value();

        if (name == TKqpReadTableFullTextIndexSettings::ItemsLimitSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.ItemsLimit = tuple.Value().Cast().Ptr();
        } else if (name == TKqpReadTableSettings::SortedSettingName) {
            settings.SetSorting(ERequestSorting::ASC);
        } else if (name == TKqpReadTableFullTextIndexSettings::SkipLimitSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.SkipLimit = tuple.Value().Cast().Ptr();
        } else if (name == TKqpReadTableFullTextIndexSettings::BFactorSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.BFactor = tuple.Value().Cast().Ptr();
        } else if (name == TKqpReadTableFullTextIndexSettings::K1FactorSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.K1Factor = tuple.Value().Cast().Ptr();
        } else if (name == TKqpReadTableFullTextIndexSettings::DefaultOperatorSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.DefaultOperator = tuple.Value().Cast().Ptr();
        } else if (name == TKqpReadTableFullTextIndexSettings::MinimumShouldMatchSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.MinimumShouldMatch = tuple.Value().Cast().Ptr();
        } else if (name == TKqpReadTableFullTextIndexSettings::ModeSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.Mode = tuple.Value().Cast().Ptr();
        } else if (name == TKqpReadTableFullTextIndexSettings::TokensSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.Tokens = tuple.Value().Cast().Ptr();
        } else if (name == TKqpReadTableFullTextIndexSettings::AllowProbeSettingName) {
            // Internal valueless marker from the optimizer, not a user option.
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 1, "AllowProbe setting must not have a value");
            settings.AllowProbe = true;
        } else if (name == TKqpReadTableFullTextIndexSettings::PrefixColumnSettingName) {
            // Value is a 2-element list: [Atom(columnName), valueExpr].
            YQL_ENSURE(tuple.Value().IsValid());
            auto list = tuple.Value().Cast<TExprList>();
            YQL_ENSURE(list.Size() == 2);
            settings.AddPrefixColumn(TString(list.Item(0).Cast<TCoAtom>().Value()), list.Item(1).Ptr());
        } else {
            YQL_ENSURE(false, "Unknown KqpReadTableFullTextIndex setting name '" << name << "'");
        }
    }

    return settings;
}

NNodes::TCoNameValueTupleList TKqpReadTableFullTextIndexSettings::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> settings;
    settings.reserve(9 + PrefixColumns.size()); // Up to nine scalar settings and one tuple per prefix column.

    if (IsSorted()) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos).Name().Build(TKqpReadTableSettings::SortedSettingName).Done());
    }

    if (ItemsLimit) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(ItemsLimitSettingName)
            .Value(ItemsLimit)
            .Done());
    }

    if (SkipLimit) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(SkipLimitSettingName)
            .Value(SkipLimit)
            .Done());
    }

    if (BFactor) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(BFactorSettingName)
            .Value(BFactor)
            .Done());
    }

    if (K1Factor) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(K1FactorSettingName)
            .Value(K1Factor)
            .Done());
    }

    if (DefaultOperator) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(DefaultOperatorSettingName)
            .Value(DefaultOperator)
            .Done());
    }

    if (MinimumShouldMatch) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(MinimumShouldMatchSettingName)
            .Value(MinimumShouldMatch)
            .Done());
    }

    if (Mode) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
        .Name().Build(ModeSettingName)
        .Value(Mode)
        .Done());
    }

    if (Tokens) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(TokensSettingName)
            .Value(Tokens)
            .Done());
    }

    if (AllowProbe) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos).Name().Build(AllowProbeSettingName).Done());
    }

    for (const auto& [name, value] : PrefixColumns) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(PrefixColumnSettingName)
            .Value<TExprList>()
                .Add<TCoAtom>().Build(name)
                .Add(value)
            .Build()
            .Done());
    }

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(settings)
        .Done();
}

TKqpReadTableSettings TKqpReadTableSettings::Parse(const NNodes::TCoNameValueTupleList& node) {
    return ParseInternal(node);
}

TKqpReadTableSettings TKqpReadTableSettings::Parse(const TKqlReadTableBase& node) {
    return TKqpReadTableSettings::Parse(node.Settings());
}

TKqpReadTableSettings TKqpReadTableSettings::Parse(const TKqlReadTableRangesBase& node) {
    return TKqpReadTableSettings::Parse(node.Settings());
}

NNodes::TCoNameValueTupleList TKqpReadTableSettings::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> settings;
    settings.reserve(3);

    if (!SkipNullKeys.empty()) {
        TVector<TExprNodePtr> keys;
        keys.reserve(SkipNullKeys.size());
        for (auto& key: SkipNullKeys) {
            keys.emplace_back(ctx.NewAtom(pos, key));
        }

        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(SkipNullKeysSettingName)
                .Value<TCoAtomList>()
                    .Add(keys)
                    .Build()
                .Done());
    }

    if (ItemsLimit) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(ItemsLimitSettingName)
                .Value(ItemsLimit)
                .Done());
    }

    if (IsReverse()) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(ReverseSettingName)
                .Done());
    }

    if (ForcePrimary) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(ForcePrimaryName)
                .Done());
    }

    if (IsSorted()) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(SortedSettingName)
                .Done());
    }

    if (RequireSortedRead) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos).Name().Build(RequireSortedReadSettingName).Done());
    }

    if (SequentialInFlight) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(SequentialSettingName)
                .Value<TCoAtom>()
                    .Value(ToString(*SequentialInFlight))
                    .Build()
                .Done());
    }

    if (TabletId) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(TabletIdName)
                .Value<TCoAtom>()
                    .Value(ToString(*TabletId))
                    .Build()
                .Done());
    }

    if (PointPrefixLen) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(PointPrefixLenSettingName)
                .Value<TCoAtom>()
                    .Value(ToString(PointPrefixLen))
                    .Build()
                .Done());
    }

    if (!IndexSelectionInfo.empty()) {
        TVector<TCoNameValueTuple> isi;

        for(auto& [indexName, indexInfo]: IndexSelectionInfo) {
            isi.emplace_back(
                Build<TCoNameValueTuple>(ctx, pos)
                    .Name()
                        .Build(indexName)
                    .Value<TCoAtom>()
                        .Value(ToString(indexInfo))
                        .Build()
                    .Done()
            );
        }

        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(IndexSelectionDebugInfoSettingName)
                .Value<TCoNameValueTupleList>()
                    .Add(isi)
                    .Build()
                .Done());
    }

    if (Sampling) {
        for (const auto& [name, value] : {
            std::pair{SamplingRateSettingName, ToString(Sampling->Rate)},
            std::pair{SamplingSeedSettingName, ToString(Sampling->Seed)},
            std::pair{SamplingMemtableStrideSettingName, ToString(Sampling->MemtableStride)}})
        {
            settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(name)
                .Value<TCoAtom>().Build(value)
                .Done());
        }
    }

    if (VectorTopKColumn) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(VectorTopKColumnSettingName)
                .Value<TCoAtom>().Build(VectorTopKColumn)
                .Done());
    }

    if (VectorTopKMetric) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(VectorTopKMetricSettingName)
                .Value<TCoAtom>().Build(VectorTopKMetric)
                .Done());
    }

    if (VectorTopKTarget) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(VectorTopKTargetSettingName)
                .Value(VectorTopKTarget)
                .Done());
    }

    if (VectorTopKLimit) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(VectorTopKLimitSettingName)
                .Value(VectorTopKLimit)
                .Done());
    }

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(settings)
        .Done();
}

void TKqpReadTableSettings::AddSkipNullKey(const TString& key) {
    for (auto& k : SkipNullKeys) {
        if (k == key) {
            return;
        }
    }
    SkipNullKeys.emplace_back(key);
}

TKqpUpsertRowsSettings TKqpUpsertRowsSettings::Parse(const TCoNameValueTupleList& settingsList) {
    TKqpUpsertRowsSettings settings;

    for (const auto& tuple : settingsList) {
        TStringBuf name = tuple.Name().Value();

        if (name == TKqpUpsertRowsSettings::InplaceSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 1);
            settings.Inplace = true;
        } else if (name == TKqpUpsertRowsSettings::IsUpdateSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 1);
            settings.IsUpdate = true;
        } else if (name == TKqpUpsertRowsSettings::AllowInconsistentWritesSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 1);
            settings.AllowInconsistentWrites = true;
        } else if (name == TKqpUpsertRowsSettings::IsConditionalUpdateSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 1);
            settings.IsConditionalUpdate = true;
        } else if (name == TKqpUpsertRowsSettings::ModeSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 2);
            settings.Mode = tuple.Value().template Cast<TCoAtom>().Value();
        } else {
            YQL_ENSURE(false, "Unknown KqpUpsertRows setting name '" << name << "'");
        }
    }

    return settings;
}

NNodes::TCoNameValueTupleList TKqpUpsertRowsSettings::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> settings;
    settings.reserve(1);

    if (Inplace) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(InplaceSettingName)
                .Done());
    }
    if (IsUpdate) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(IsUpdateSettingName)
                .Done());
    }
    if (IsConditionalUpdate) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(IsConditionalUpdateSettingName)
                .Done());
    }
    if (AllowInconsistentWrites) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(AllowInconsistentWritesSettingName)
                .Done());
    }

    if (!Mode.empty()) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(ModeSettingName)
                .Value<TCoAtom>().Build(Mode)
                .Done());
    }

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(settings)
        .Done();
}

TKqpDeleteRowsSettings TKqpDeleteRowsSettings::Parse(const NNodes::TCoNameValueTupleList& settingsList) {
    TKqpDeleteRowsSettings settings;

    for (const auto& tuple : settingsList) {
        TStringBuf name = tuple.Name().Value();

        if (name == TKqpDeleteRowsSettings::IsConditionalDeleteSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 1);
            settings.IsConditionalDelete = true;
        } else {
            YQL_ENSURE(false, "Unknown KqpDeleteRows setting name '" << name << "'");
        }
    }

    return settings;
}

NNodes::TCoNameValueTupleList TKqpDeleteRowsSettings::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> settings;
    settings.reserve(1);

    if (IsConditionalDelete) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(IsConditionalDeleteSettingName)
                .Done());
    }

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(settings)
        .Done();
}

TCoNameValueTupleList TKqpReadTableExplainPrompt::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> prompt;
    prompt.reserve(2);

    TVector<TExprNodePtr> keys;
    keys.reserve(UsedKeyColumns.size());

    for (auto& key: UsedKeyColumns) {
        keys.emplace_back(ctx.NewAtom(pos, key));
    }

    prompt.emplace_back(
        Build<TCoNameValueTuple>(ctx, pos)
            .Name()
                .Build(UsedKeyColumnsName)
            .Value<TCoAtomList>()
                .Add(keys)
                .Build()
            .Done()
    );

    if (ExpectedMaxRanges) {
        prompt.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(ExpectedMaxRangesName)
                .Value<TCoAtom>()
                    .Build(ToString(*ExpectedMaxRanges))
                .Done()
        );
    }


    if (!IndexSelectionInfo.empty()) {
        TVector<TCoNameValueTuple> isi;

        for(auto& [indexName, indexInfo]: IndexSelectionInfo) {
            isi.emplace_back(
                Build<TCoNameValueTuple>(ctx, pos)
                    .Name()
                        .Build(indexName)
                    .Value<TCoAtom>()
                        .Value(ToString(indexInfo))
                        .Build()
                    .Done()
            );
        }

        prompt.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(IndexSelectionDebugInfoSettingName)
                .Value<TCoNameValueTupleList>()
                    .Add(isi)
                    .Build()
                .Done());
    }

    prompt.emplace_back(
        Build<TCoNameValueTuple>(ctx, pos)
            .Name()
                .Build(PointPrefixLenName)
            .Value<TCoAtom>()
                .Build(ToString(PointPrefixLen))
            .Done());

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(prompt)
        .Done();
}

TKqpReadTableExplainPrompt TKqpReadTableExplainPrompt::Parse(const NNodes::TKqlReadTableRangesBase& node) {
    return TKqpReadTableExplainPrompt::Parse(node.ExplainPrompt());
}

TKqpReadTableExplainPrompt TKqpReadTableExplainPrompt::Parse(const NNodes::TCoNameValueTupleList& node) {
    TKqpReadTableExplainPrompt prompt;

    for (const auto& tuple : node) {
        TStringBuf name = tuple.Name().Value();

        if (name == TKqpReadTableExplainPrompt::UsedKeyColumnsName) {
            for (const auto& key : tuple.Value().template Cast<TCoAtomList>()) {
                prompt.UsedKeyColumns.emplace_back(TString(key.Value()));
            }

            continue;
        }

        if (name == TKqpReadTableExplainPrompt::IndexSelectionDebugInfoSettingName) {
            YQL_ENSURE(tuple.Ref().ChildrenSize() == 2);
            auto lv = tuple.Value().Cast<TCoNameValueTupleList>();
            for(const auto& kv: lv) {
                prompt.IndexSelectionInfo.emplace(kv.Name().Value(), kv.Value().Cast<TCoAtom>().Value());
            }
            continue;
        }

        if (name == TKqpReadTableExplainPrompt::ExpectedMaxRangesName) {
            prompt.ExpectedMaxRanges = FromString<ui64>(TString(tuple.Value().template Cast<TCoAtom>()));
            continue;
        }

        if (name == TKqpReadTableExplainPrompt::PointPrefixLenName) {
            prompt.PointPrefixLen = FromString<ui64>(TString(tuple.Value().template Cast<TCoAtom>()));
            continue;
        }

        YQL_ENSURE(false, "Unknown KqpReadTableRanges explain prompt name '" << name << "'");
    }

    return prompt;
}

TString KqpExprToPrettyString(const TExprNode& expr, TExprContext& ctx, bool enableCompilerOptimizations) {
    try {
        // Conversion tables and AST nodes live only until printing finishes.
        // Release their allocations together; the expression owns atom text
        // for the entire conversion and printing interval.
        std::optional<TMemoryPool> pool;
        std::optional<TMemoryPoolAllocator> allocator;
        TConvertToAstSettings settings;
        if (enableCompilerOptimizations) {
            pool.emplace(4096);
            allocator.emplace(&*pool);
            settings.Allocator = &*allocator;
            settings.RefAtoms = true;
        }
        settings.AllowFreeArgs = true;
        settings.NoInlineFunc = [] (const TExprNode& exprNode) {
            TExprBase node(&exprNode);

            if (node.Maybe<TDqStageBase>()) {
                return true;
            }

            if (node.Maybe<TDqConnection>()) {
                return true;
            }

            if (node.Maybe<TKqlReadTableBase>()) {
                return true;
            }

            if (node.Maybe<TKqlReadTableRangesBase>()) {
                return true;
            }

            return false;
        };

        auto ast = ConvertToAst(expr, ctx, settings);
        TStringStream exprStream;
        YQL_ENSURE(ast.Root);
        ast.Root->PrettyPrintTo(exprStream, NYql::TAstPrintFlags::PerLine | NYql::TAstPrintFlags::ShortQuote);
        TString exprText = exprStream.Str();

        return exprText;
    } catch (const std::exception& e) {
        return TStringBuilder() << "Failed to render expression to pretty string: " << e.what();
    }
}

TString KqpExprToPrettyString(const TExprBase& expr, TExprContext& ctx, bool enableCompilerOptimizations) {
    return KqpExprToPrettyString(expr.Ref(), ctx, enableCompilerOptimizations);
}

TString PrintKqpStageOnly(const TDqStageBase& stage, TExprContext& ctx) {
    if (stage.Inputs().Empty()) {
        return KqpExprToPrettyString(stage, ctx);
    }

    TNodeOnNodeOwnedMap replaces;
    for (ui64 i = 0; i < stage.Inputs().Size(); ++i) {
        auto input = stage.Inputs().Item(i);
        auto param = Build<TCoParameter>(ctx, input.Pos())
            .Name().Build(TStringBuilder() << "stage_input_" << i)
            .Type(ExpandType(input.Pos(), *input.Ref().GetTypeAnn(), ctx))
            .Done();

        replaces[input.Raw()] = param.Ptr();
    }

    auto newStage = ctx.ReplaceNodes(stage.Ptr(), replaces);
    return KqpExprToPrettyString(TExprBase(newStage), ctx);
}

TAutoPtr<IGraphTransformer> GetDqIntegrationPeepholeTransformer(bool beforeDqTransforms, TIntrusivePtr<TTypeAnnotationContext> typesCtx) {
    TTransformationPipeline dqIntegrationPeepholePipeline(typesCtx);
    for (auto* dqIntegration : GetUniqueIntegrations(*typesCtx)) {
        dqIntegration->ConfigurePeepholePipeline(beforeDqTransforms, {}, &dqIntegrationPeepholePipeline);
    }
    return dqIntegrationPeepholePipeline.Build();
}

NNodes::TCoNameValueTupleList TKqpStreamLookupSettings::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> settings;

    auto strategyTypeToString = [](const EStreamLookupStrategyType& type) {
        switch (type) {
            case EStreamLookupStrategyType::Unspecified:
                break;
            case EStreamLookupStrategyType::LookupRows:
                return LookupStrategyName;
            case EStreamLookupStrategyType::LookupUniqueRows:
                return LookupUniqueStrategyName;
            case EStreamLookupStrategyType::LookupJoinRows:
                return LookupJoinStrategyName;
            case EStreamLookupStrategyType::LookupSemiJoinRows:
                return LookupSemiJoinStrategyName;
            case EStreamLookupStrategyType::LockAndLookupRows:
                return LockAndLookupStrategyName;
        }

        YQL_ENSURE(false, "Unspecified stream lookup startegy type: " << type);
    };

    settings.emplace_back(
        Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(StrategySettingName)
            .Value<TCoAtom>().Build(strategyTypeToString(Strategy))
        .Done()
    );

    if (LookupJoinUniqueKeys) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build("LookupJoinUniqueKeys")
            .Value<TCoAtom>().Build("true")
            .Done());
    }

    if (KeepRowsOrder) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(KeepRowsOrderSettingName)
            .Done());
    }

    if (MaxRowsProcessing) {
        settings.emplace_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(MaxRowsProcessingSettingName)
            .Value<TCoAtom>().Build(ToString(*MaxRowsProcessing))
            .Done());
    }

    if (AllowNullKeysPrefixSize) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(AllowNullKeysSettingName)
                .Value<TCoAtom>().Build(ToString(*AllowNullKeysPrefixSize))
            .Done()
        );
    }

    if (VectorTopColumn) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(VectorTopColumnSettingName)
                .Value<TCoAtom>().Build(VectorTopColumn)
            .Done()
        );
    }

    if (VectorTopIndex) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(VectorTopIndexSettingName)
                .Value<TCoAtom>().Build(VectorTopIndex)
            .Done()
        );
    }

    if (VectorTopTarget) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(VectorTopTargetSettingName)
                .Value(VectorTopTarget)
                .Done());
    }

    if (VectorTopLimit) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name()
                    .Build(VectorTopLimitSettingName)
                .Value(VectorTopLimit)
                .Done());
    }

    if (VectorTopDistinct) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(VectorTopDistinctSettingName)
                .Done());
    }

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(settings)
        .Done();
}

bool TKqpStreamLookupSettings::HasVectorTopColumn(const NNodes::TCoNameValueTupleList& list) {
    for (const auto& tuple : list) {
        auto name = tuple.Name().Value();
        if (name == VectorTopColumnSettingName) {
            return true;
        }
    }
    return false;
}

bool TKqpStreamLookupSettings::HasVectorTopColumn(const NNodes::TKqlStreamLookupTable& node) {
    return TKqpStreamLookupSettings::HasVectorTopColumn(node.Settings());
}

TKqpStreamLookupSettings TKqpStreamLookupSettings::Parse(const NNodes::TCoNameValueTupleList& list) {
    TKqpStreamLookupSettings settings;

    auto getLookupStrategyType = [](const TStringBuf& type) {
        if (type == LookupStrategyName) {
            return EStreamLookupStrategyType::LookupRows;
        } else if (type == LookupUniqueStrategyName) {
            return EStreamLookupStrategyType::LookupUniqueRows;
        } else if (type == LookupJoinStrategyName) {
            return EStreamLookupStrategyType::LookupJoinRows;
        } else if (type == LookupSemiJoinStrategyName) {
            return EStreamLookupStrategyType::LookupSemiJoinRows;
        } else if (type == LockAndLookupStrategyName) {
            return EStreamLookupStrategyType::LockAndLookupRows;
        } else {
            YQL_ENSURE(false, "Unknown stream lookup startegy type: " << type);
        }
    };

    for (const auto& tuple : list) {
        auto name = tuple.Name().Value();
        if (name == StrategySettingName) {
            YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
            settings.Strategy = getLookupStrategyType(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == "LookupJoinUniqueKeys") {
            settings.LookupJoinUniqueKeys = FromString<bool>(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == KeepRowsOrderSettingName) {
            settings.KeepRowsOrder = true;
        } else if (name == MaxRowsProcessingSettingName) {
            YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
            settings.MaxRowsProcessing = FromString<ui64>(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == AllowNullKeysSettingName) {
            YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
            settings.AllowNullKeysPrefixSize = FromString<ui32>(tuple.Value().Cast<TCoAtom>().Value());
        } else if (name == VectorTopColumnSettingName) {
            YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
            settings.VectorTopColumn = tuple.Value().Cast<TCoAtom>().Value();
        } else if (name == VectorTopIndexSettingName) {
            YQL_ENSURE(tuple.Value().Maybe<TCoAtom>());
            settings.VectorTopIndex = tuple.Value().Cast<TCoAtom>().Value();
        } else if (name == VectorTopTargetSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.VectorTopTarget = tuple.Value().Cast().Ptr();
        } else if (name == VectorTopLimitSettingName) {
            YQL_ENSURE(tuple.Value().IsValid());
            settings.VectorTopLimit = tuple.Value().Cast().Ptr();
        } else if (name == VectorTopDistinctSettingName) {
            settings.VectorTopDistinct = true;
        } else {
            YQL_ENSURE(false, "Unknown KqpStreamLookup setting name '" << name << "'");
        }
    }

    return settings;
}

TKqpStreamLookupSettings TKqpStreamLookupSettings::Parse(const NNodes::TKqlStreamLookupTable& node) {
    return TKqpStreamLookupSettings::Parse(node.Settings());
}

TKqpStreamLookupSettings TKqpStreamLookupSettings::Parse(const NNodes::TKqlStreamLookupIndex& node) {
    return TKqpStreamLookupSettings::Parse(node.Settings());
}

TKqpStreamLookupSettings TKqpStreamLookupSettings::Parse(const NNodes::TKqpCnStreamLookup& node) {
    return TKqpStreamLookupSettings::Parse(node.Settings());
}

NNodes::TCoNameValueTupleList TKqpDeleteRowsIndexSettings::BuildNode(TExprContext& ctx, TPositionHandle pos) const {
    TVector<TCoNameValueTuple> settings;

    if (SkipLookup) {
        settings.emplace_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(SkipLookupSettingName)
            .Done()
        );
    }

    return Build<TCoNameValueTupleList>(ctx, pos)
        .Add(settings)
        .Done();
}

TKqpDeleteRowsIndexSettings TKqpDeleteRowsIndexSettings::Parse(const NNodes::TKqlDeleteRowsIndex& del) {
    TKqpDeleteRowsIndexSettings settings;
    if (del.Settings()) {
        for (const auto& tuple: del.Settings().Cast()) {
            auto name = tuple.Name().Value();
            if (name == SkipLookupSettingName) {
                settings.SkipLookup = true;
            }
        }
    }
    return settings;
}

} // namespace NYql
