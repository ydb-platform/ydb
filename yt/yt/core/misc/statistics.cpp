#include "statistics.h"

#include <yt/yt/core/phoenix/type_def.h>

#include "statistic_path.h"

#include <yt/yt/core/ypath/token.h>
#include <yt/yt/core/ypath/tokenizer.h>

#include <yt/yt/core/yson/parser.h>
#include <yt/yt/core/yson/writer.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/helpers.h>
#include <yt/yt/core/ytree/serialize.h>

#include <library/cpp/yt/string/stream.h>

namespace NYT {

using namespace NYTree;
using namespace NYson;
using namespace NStatisticPath;

////////////////////////////////////////////////////////////////////////////////

TSummary::TSummary()
{
    Reset();
}

TSummary::TSummary(i64 sum, i64 count, i64 min, i64 max, std::optional<i64> last)
    : Sum_(sum)
    , Count_(count)
    , Min_(min)
    , Max_(max)
    , Last_(last)
{ }

void TSummary::AddSample(i64 sample)
{
    Sum_ += sample;
    Count_ += 1;
    Min_ = std::min(Min_, sample);
    Max_ = std::max(Max_, sample);
    Last_ = sample;
}

void TSummary::Merge(const TSummary& summary)
{
    Sum_ += summary.GetSum();
    Count_ += summary.GetCount();
    Min_ = std::min(Min_, summary.GetMin());
    Max_ = std::max(Max_, summary.GetMax());
    // This method used to aggregate summaries of different objects. Last is intentionally dropped.
    Last_ = std::nullopt;
}

void TSummary::Reset()
{
    Sum_ = 0;
    Count_ = 0;
    Min_ = std::numeric_limits<i64>::max();
    Max_ = std::numeric_limits<i64>::min();
    Last_ = std::nullopt;
}

void TSummary::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Sum_);
    PHOENIX_REGISTER_FIELD(2, Count_);
    PHOENIX_REGISTER_FIELD(3, Min_);
    PHOENIX_REGISTER_FIELD(4, Max_);
    PHOENIX_REGISTER_FIELD(5, Last_);
}

PHOENIX_DEFINE_TYPE(TSummary);

void Serialize(const TSummary& summary, IYsonConsumer* consumer)
{
    BuildYsonFluently(consumer)
        .BeginMap()
            .Item("sum").Value(summary.GetSum())
            .Item("count").Value(summary.GetCount())
            .Item("min").Value(summary.GetMin())
            .Item("max").Value(summary.GetMax())
            .OptionalItem("last", summary.GetLast())
        .EndMap();
}

bool TSummary::operator==(const TSummary& other) const
{
    return
        Sum_ == other.Sum_ &&
        Count_ == other.Count_ &&
        Min_ == other.Min_ &&
        Max_ == other.Max_ &&
        Last_ == other.Last_;
}

////////////////////////////////////////////////////////////////////////////////

TSummary& TStatistics::GetSummary(const TStatisticPath& path)
{
    auto [it, _] = CheckedEmplaceStatistic(Data_, path, TSummary());
    return it->second;
}

void TStatistics::AddSample(const TStatisticPath& path, i64 sample)
{
    GetSummary(path).AddSample(sample);
}

void TStatistics::AddSample(const TStatisticPath& path, const INodePtr& sample)
{
    ProcessNodeWithCallback(path, sample, [this] (const auto&... args) {
        AddSample(args...);
    });
}

void TStatistics::ReplacePathWithSample(const TStatisticPath& path, const i64 sample)
{
    auto& summary = GetSummary(path);
    summary.Reset();
    summary.AddSample(sample);
}

void TStatistics::ReplacePathWithSample(const TStatisticPath& path, const INodePtr& sample)
{
    ProcessNodeWithCallback(path, sample, [this] (const auto&... args) {
        ReplacePathWithSample(args...);
    });
}

template <class TCallback>
void TStatistics::ProcessNodeWithCallback(const TStatisticPath& path, const NYTree::INodePtr& sample, TCallback callback)
{
    switch (sample->GetType()) {
        case ENodeType::Int64:
            callback(path, sample->AsInt64()->GetValue());
            break;

        case ENodeType::Uint64:
            callback(path, static_cast<i64>(sample->AsUint64()->GetValue()));
            break;

        case ENodeType::Map:
            for (const auto& [key, child] : sample->AsMap()->GetChildren()) {
                callback(path / TStatisticPathLiteral(std::string(key)), child);
            }
            break;

        default:
            THROW_ERROR_EXCEPTION(
                "Invalid statistics type: expected map or integral type but found sample of type %Qlv",
                sample->GetType())
                .With("sample", sample);
    }
}

void TStatistics::Merge(const TStatistics& statistics)
{
    for (const auto& [path, summary] : statistics.Data()) {
        GetSummary(path).Merge(summary);
    }
}

void TStatistics::MergeWithOverride(const TStatistics& statistics)
{
    const auto& otherData = statistics.Data();
    Data_.insert(otherData.begin(), otherData.end());
}

// TODO(pavook) quite funky implementation details. Should we move this into statistic_path.h?
TStatistics::TSummaryRange TStatistics::GetRangeByPrefix(const TStatisticPath& prefix) const
{
    // lower_bound is equivalent to upper_bound in this case, but upper_bound is semantically better.
    auto begin = Data().upper_bound(prefix);
    // This will effectively return an iterator to the first path not starting with "`prefix`/".
    auto end = Data().lower_bound(ParseStatisticPath(prefix.Path() + std::string(1, TChar(Delimiter + 1))).ValueOrThrow());
    return TSummaryRange(begin, end);
}

void TStatistics::RemoveRangeByPrefix(const TStatisticPath& prefixPath)
{
    auto range = GetRangeByPrefix(prefixPath);
    Data_.erase(range.begin(), range.end());
}

// NB: Timestamp_ is not registered; it is only used by the YSON representation.
void TStatistics::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Data_);
}

PHOENIX_DEFINE_TYPE(TStatistics);

void Serialize(const TStatistics& statistics, IYsonConsumer* consumer)
{
    using NYT::Serialize;

    if (statistics.GetTimestamp()) {
        consumer->OnBeginAttributes();
        consumer->OnKeyedItem("timestamp");
        NYTree::Serialize(*statistics.GetTimestamp(), consumer);
        consumer->OnEndAttributes();
    }

    SerializeStatisticPathsMap<TSummary>(
        statistics.Data(),
        consumer,
        [] (const TStatisticPath&, const TSummary& summary, IYsonConsumer* consumer) {
            Serialize(summary, consumer);
        });
}

namespace {

////////////////////////////////////////////////////////////////////////////////

bool IsSummaryFieldName(TStringBuf name)
{
    return name == "sum" || name == "count" || name == "min" || name == "max" || name == "last";
}

bool CanSerializeAsScalar(const TStatisticPath& path, const TSummary& summary)
{
    if (IsSummaryFieldName(path.Back())) {
        return false;
    }

    auto last = summary.GetLast();
    return summary.GetCount() == 1 &&
        last &&
        summary.GetSum() == summary.GetMin() &&
        summary.GetSum() == summary.GetMax() &&
        summary.GetSum() == *last;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

TYsonString SerializeCompactStatistics(const TStatistics& statistics)
{
    std::string data;
    TStdStringOutput output(data);
    TBufferedYsonWriter writer(&output);
    if (auto timestamp = statistics.GetTimestamp()) {
        writer.OnBeginAttributes();
        writer.OnKeyedItem("timestamp");
        NYTree::Serialize(*timestamp, &writer);
        writer.OnEndAttributes();
    }
    SerializeStatisticPathsMap<TSummary>(
        statistics.Data(),
        &writer,
        [] (const TStatisticPath& path, const TSummary& summary, IYsonConsumer* consumer) {
            if (CanSerializeAsScalar(path, summary)) {
                consumer->OnInt64Scalar(summary.GetSum());
            } else {
                Serialize(summary, consumer);
            }
        });
    writer.Flush();
    return TYsonString(std::move(data));
}

// Helper function for GetNumericValue.
i64 GetSum(const TSummary& summary)
{
    return summary.GetSum();
}

i64 GetNumericValue(const TStatistics& statistics, const TStatisticPath& path)
{
    auto value = FindNumericValue(statistics, path);
    if (!value) {
        THROW_ERROR_EXCEPTION("Statistics is not present")
            .With("requested_path", path);
    } else {
        return *value;
    }
}

std::optional<i64> FindNumericValue(const TStatistics& statistics, const TStatisticPath& path)
{
    auto summary = FindSummary(statistics, path);
    return summary ? std::make_optional(summary->GetSum()) : std::nullopt;
}

std::optional<TSummary> FindSummary(const TStatistics& statistics, const TStatisticPath& path)
{
    const auto& data = statistics.Data();
    auto iterator = data.lower_bound(path);
    if (iterator != data.end() && iterator->first != path &&
        iterator->first.StartsWith(path))
    {
        THROW_ERROR_EXCEPTION("Invalid statistics type: cannot get summary since it is a map")
            .With("requested_path", path);
    } else if (iterator == data.end() || iterator->first != path) {
        return std::nullopt;
    } else {
        return iterator->second;
    }
}

////////////////////////////////////////////////////////////////////////////////

// TODO(pavook) anonymous namespace?
class TStatisticsBuildingConsumer
    : public TYsonConsumerBase
    , public IBuildingYsonConsumer<TStatistics>
{
public:
    explicit TStatisticsBuildingConsumer(bool allowSingletons = false)
        : AllowSingletons_(allowSingletons)
    { }

    void OnStringScalar(TStringBuf value) override
    {
        if (!AtAttributes_) {
            THROW_ERROR_EXCEPTION("String scalars are not allowed for statistics");
        }
        Statistics_.SetTimestamp(ConvertTo<TInstant>(value));
    }

    void OnInt64Scalar(i64 value) override
    {
        if (AtAttributes_) {
            THROW_ERROR_EXCEPTION("Timestamp should have string type");
        }
        if (AllowSingletons_ && !IsSummaryFieldName(LastKey_)) {
            auto path = CurrentPath_ / TStatisticPathLiteral(LastKey_);
            TSummary summary(value, /*count*/ 1, value, value, value);
            auto [it, inserted] = CheckedEmplaceStatistic(Statistics_.Data_, path, summary);
            if (!inserted) {
                it->second = summary;
            }
            return;
        }
        bool isFieldKnown = true;
        AtSummaryMap_ = true;
        if (LastKey_ == "sum") {
            CurrentSummary_.Sum_ = value;
        } else if (LastKey_ == "count") {
            CurrentSummary_.Count_ = value;
        } else if (LastKey_ == "min") {
            CurrentSummary_.Min_ = value;
        } else if (LastKey_ == "max") {
            CurrentSummary_.Max_ = value;
        } else if (LastKey_ == "last") {
            CurrentSummary_.Last_ = value;
            LastFound_ = true;
        } else {
            isFieldKnown = false;
        }

        if (isFieldKnown) {
            ++FilledSummaryFields_;
        }
    }

    void OnUint64Scalar(ui64 /*value*/) override
    {
        THROW_ERROR_EXCEPTION("Uint64 scalars are not allowed for statistics");
    }

    void OnDoubleScalar(double /*value*/) override
    {
        THROW_ERROR_EXCEPTION("Double scalars are not allowed for statistics");
    }

    void OnBooleanScalar(bool /*value*/) override
    {
        THROW_ERROR_EXCEPTION("Boolean scalars are not allowed for statistics");
    }

    void OnEntity() override
    {
        THROW_ERROR_EXCEPTION("Entities are not allowed for statistics");
    }

    void OnBeginList() override
    {
        THROW_ERROR_EXCEPTION("Lists are not allowed for statistics");
    }

    void OnListItem() override
    {
        THROW_ERROR_EXCEPTION("Lists are not allowed for statistics");
    }

    void OnEndList() override
    {
        THROW_ERROR_EXCEPTION("Lists are not allowed for statistics");
    }

    void OnBeginMap() override
    {
        // If we are here, we are either:
        // * at the root (then do nothing)
        // * at some directory (then the last key was the directory name)
        if (!FirstMapOpen_) {
            FirstMapOpen_ = true;
        } else {
            // TODO(pavook) is it okay to throw here?
            auto literal = TStatisticPathLiteral(LastKey_);
            if (CurrentPath_.Empty()) {
                CurrentPath_ = std::move(literal);
            } else {
                CurrentPath_.Append(literal);
            }
            LastKey_.clear();
        }
    }

    void OnKeyedItem(TStringBuf key) override
    {
        if (AtAttributes_) {
            if (key != "timestamp") {
                THROW_ERROR_EXCEPTION("Attributes other than \"timestamp\" are not allowed");
            }
        } else {
            LastKey_ = key;
        }
    }

    void OnEndMap() override
    {
        if (AtSummaryMap_) {
            int requiredFilledSummaryFields = FilledSummaryFields_ - (LastFound_ ? 1 : 0);
            if (requiredFilledSummaryFields != 4) {
                THROW_ERROR_EXCEPTION("All 4 required summary fields must be filled for statistics, but found %v",
                    requiredFilledSummaryFields);
            }
            if (!LastFound_) {
                CurrentSummary_.Last_ = std::nullopt;
            }
            auto [it, inserted] = CheckedEmplaceStatistic(Statistics_.Data_, CurrentPath_, CurrentSummary_);
            if (!inserted) {
                it->second = CurrentSummary_;
            }
            FilledSummaryFields_ = 0;
            LastFound_ = false;
            AtSummaryMap_ = false;
        }

        if (!CurrentPath_.Empty()) {
            // We need to go to the parent.
            CurrentPath_.PopBack();
        } else {
            FirstMapOpen_ = false;
        }
    }

    void OnBeginAttributes() override
    {
        if (!CurrentPath_.Empty()) {
            THROW_ERROR_EXCEPTION("Attributes are not allowed for statistics");
        }
        AtAttributes_ = true;
    }

    void OnEndAttributes() override
    {
        AtAttributes_ = false;
    }

    TStatistics Finish() && override
    {
        return std::move(Statistics_);
    }

private:
    const bool AllowSingletons_;

    TStatistics Statistics_;

    TStatisticPath CurrentPath_;

    TSummary CurrentSummary_;
    i64 FilledSummaryFields_ = 0;
    bool LastFound_ = false;

    std::string LastKey_;

    bool FirstMapOpen_ = false;
    bool AtSummaryMap_ = false;
    bool AtAttributes_ = false;
};

void CreateBuildingYsonConsumer(std::unique_ptr<IBuildingYsonConsumer<TStatistics>>* buildingConsumer, EYsonType ysonType)
{
    YT_VERIFY(ysonType == EYsonType::Node);
    *buildingConsumer = std::make_unique<TStatisticsBuildingConsumer>();
}

TStatistics ParseCompactStatistics(TYsonStringBuf yson)
{
    YT_VERIFY(yson.GetType() == EYsonType::Node);
    TStatisticsBuildingConsumer consumer(/*allowSingletons*/ true);
    ParseYsonStringBuffer(yson.AsStringBuf(), yson.GetType(), &consumer);
    return std::move(consumer).Finish();
}

////////////////////////////////////////////////////////////////////////////////

TStatisticsConsumer::TStatisticsConsumer(TSampleHandler sampleHandler)
    : TreeBuilder_(CreateBuilderFromFactory(GetEphemeralNodeFactory()))
    , SampleHandler_(sampleHandler)
{ }

void TStatisticsConsumer::OnMyListItem()
{
    TreeBuilder_->BeginTree();
    Forward(
        TreeBuilder_.get(),
        [this] {
            auto node = TreeBuilder_->EndTree();
            SampleHandler_.Run(node);
        },
        EYsonType::Node);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
