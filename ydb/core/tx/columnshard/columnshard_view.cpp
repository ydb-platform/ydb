#include "columnshard_impl.h"
#include "columnshard_view.h"
#include "portion_dump_http.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <library/cpp/json/writer/json.h>
#include <library/cpp/monlib/service/pages/mon_page.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <util/datetime/base.h>
#include <util/generic/algorithm.h>

#include <limits>

namespace NKikimr::NColumnShard {

namespace {

bool HasPkSchema(const std::shared_ptr<arrow::Schema>& schema) {
    return schema && schema->num_fields() > 0;
}

bool HasPkRowSchema(const NArrow::TSimpleRow& row) {
    return HasPkSchema(row.GetSchema());
}

TString BinaryToHexKey(const char* data, size_t size) {
    static const char hexDigits[] = "0123456789abcdef";
    TString result;
    result.reserve(size * 2);
    for (size_t i = 0; i < size; ++i) {
        const unsigned char byte = static_cast<unsigned char>(data[i]);
        result.push_back(hexDigits[byte >> 4]);
        result.push_back(hexDigits[byte & 0x0f]);
    }
    return result;
}

std::optional<TString> BinaryScalarToHexKey(const std::shared_ptr<arrow::Buffer>& buffer) {
    if (!buffer) {
        return std::nullopt;
    }
    return BinaryToHexKey(reinterpret_cast<const char*>(buffer->data()), buffer->size());
}

void WriteJsonForHtmlScript(IOutputStream& out, const NJson::TJsonValue& value) {
    NJsonWriter::TBuf buf(NJsonWriter::HEM_DONT_ESCAPE_HTML, &out);
    buf.WriteJsonValue(&value, false);
}

bool UsesCompressedPkView(const arrow::Type::type typeId) {
    switch (typeId) {
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::UINT8:
        case arrow::Type::UINT16:
        case arrow::Type::UINT32:
        case arrow::Type::TIMESTAMP:
        case arrow::Type::DATE32:
        case arrow::Type::DATE64:
        case arrow::Type::TIME32:
        case arrow::Type::TIME64:
        case arrow::Type::DURATION:
        case arrow::Type::INTERVAL_MONTHS:
        case arrow::Type::INTERVAL_DAY_TIME:
            return false;
        default:
            return true;
    }
}

bool IsTemporalPkType(const arrow::Type::type typeId) {
    switch (typeId) {
        case arrow::Type::TIMESTAMP:
        case arrow::Type::DATE32:
        case arrow::Type::DATE64:
        case arrow::Type::TIME32:
        case arrow::Type::TIME64:
        case arrow::Type::DURATION:
        case arrow::Type::INTERVAL_MONTHS:
        case arrow::Type::INTERVAL_DAY_TIME:
            return true;
        default:
            return false;
    }
}

std::optional<double> GetPk0NumericValue(const NArrow::TSimpleRow& row) {
    if (!HasPkRowSchema(row)) {
        return std::nullopt;
    }
    const auto scalar = row.GetScalar(0);
    if (!scalar || !scalar->is_valid) {
        return std::nullopt;
    }
    switch (scalar->type->id()) {
        case arrow::Type::INT8:
            return static_cast<double>(static_cast<const arrow::Int8Scalar&>(*scalar).value);
        case arrow::Type::INT16:
            return static_cast<double>(static_cast<const arrow::Int16Scalar&>(*scalar).value);
        case arrow::Type::INT32:
            return static_cast<double>(static_cast<const arrow::Int32Scalar&>(*scalar).value);
        case arrow::Type::INT64:
            return static_cast<double>(static_cast<const arrow::Int64Scalar&>(*scalar).value);
        case arrow::Type::UINT8:
            return static_cast<double>(static_cast<const arrow::UInt8Scalar&>(*scalar).value);
        case arrow::Type::UINT16:
            return static_cast<double>(static_cast<const arrow::UInt16Scalar&>(*scalar).value);
        case arrow::Type::UINT32:
            return static_cast<double>(static_cast<const arrow::UInt32Scalar&>(*scalar).value);
        case arrow::Type::UINT64:
            return static_cast<double>(static_cast<const arrow::UInt64Scalar&>(*scalar).value);
        case arrow::Type::TIMESTAMP:
            return static_cast<double>(static_cast<const arrow::TimestampScalar&>(*scalar).value);
        case arrow::Type::DATE32:
            return static_cast<double>(static_cast<const arrow::Date32Scalar&>(*scalar).value);
        case arrow::Type::DATE64:
            return static_cast<double>(static_cast<const arrow::Date64Scalar&>(*scalar).value);
        case arrow::Type::TIME32:
            return static_cast<double>(static_cast<const arrow::Time32Scalar&>(*scalar).value);
        case arrow::Type::TIME64:
            return static_cast<double>(static_cast<const arrow::Time64Scalar&>(*scalar).value);
        case arrow::Type::DURATION:
            return static_cast<double>(static_cast<const arrow::DurationScalar&>(*scalar).value);
        case arrow::Type::INTERVAL_MONTHS:
            return static_cast<double>(static_cast<const arrow::MonthIntervalScalar&>(*scalar).value);
        case arrow::Type::INTERVAL_DAY_TIME: {
            const auto& interval = static_cast<const arrow::DayTimeIntervalScalar&>(*scalar).value;
            return static_cast<double>(interval.days) * 86400000.0 + interval.milliseconds;
        }
        default:
            return std::nullopt;
    }
}

TString GetPkDisplayLabel(const NArrow::TSimpleRow& row) {
    if (!HasPkRowSchema(row)) {
        return {};
    }
    TString debug = row.DebugString();
    if (debug.EndsWith(',')) {
        debug.pop_back();
    }
    if (debug == "NULL") {
        return {};
    }
    return debug;
}

std::optional<TString> ScalarToCanonicalKey(const std::shared_ptr<arrow::Scalar>& scalar) {
    if (!scalar || !scalar->is_valid) {
        return std::nullopt;
    }
    switch (scalar->type->id()) {
        case arrow::Type::STRING: {
            const auto& value = static_cast<const arrow::StringScalar&>(*scalar).value;
            return value ? TString(value->ToString()) : TString{};
        }
        case arrow::Type::LARGE_STRING: {
            const auto& value = static_cast<const arrow::LargeStringScalar&>(*scalar).value;
            return value ? TString(value->ToString()) : TString{};
        }
        case arrow::Type::BINARY: {
            const auto& value = static_cast<const arrow::BinaryScalar&>(*scalar).value;
            return BinaryScalarToHexKey(value);
        }
        case arrow::Type::LARGE_BINARY: {
            const auto& value = static_cast<const arrow::LargeBinaryScalar&>(*scalar).value;
            return BinaryScalarToHexKey(value);
        }
        case arrow::Type::FIXED_SIZE_BINARY: {
            const auto& value = static_cast<const arrow::FixedSizeBinaryScalar&>(*scalar).value;
            return BinaryScalarToHexKey(value);
        }
        case arrow::Type::BOOL:
            return static_cast<const arrow::BooleanScalar&>(*scalar).value ? TString("true") : TString("false");
        case arrow::Type::INT8:
            return ToString(static_cast<const arrow::Int8Scalar&>(*scalar).value);
        case arrow::Type::INT16:
            return ToString(static_cast<const arrow::Int16Scalar&>(*scalar).value);
        case arrow::Type::INT32:
            return ToString(static_cast<const arrow::Int32Scalar&>(*scalar).value);
        case arrow::Type::INT64:
            return ToString(static_cast<const arrow::Int64Scalar&>(*scalar).value);
        case arrow::Type::UINT8:
            return ToString(static_cast<const arrow::UInt8Scalar&>(*scalar).value);
        case arrow::Type::UINT16:
            return ToString(static_cast<const arrow::UInt16Scalar&>(*scalar).value);
        case arrow::Type::UINT32:
            return ToString(static_cast<const arrow::UInt32Scalar&>(*scalar).value);
        case arrow::Type::UINT64:
            return ToString(static_cast<const arrow::UInt64Scalar&>(*scalar).value);
        case arrow::Type::FLOAT:
            return ToString(static_cast<const arrow::FloatScalar&>(*scalar).value);
        case arrow::Type::DOUBLE:
            return ToString(static_cast<const arrow::DoubleScalar&>(*scalar).value);
        case arrow::Type::TIMESTAMP:
            return ToString(static_cast<const arrow::TimestampScalar&>(*scalar).value);
        case arrow::Type::DATE32:
            return ToString(static_cast<const arrow::Date32Scalar&>(*scalar).value);
        case arrow::Type::DATE64:
            return ToString(static_cast<const arrow::Date64Scalar&>(*scalar).value);
        case arrow::Type::TIME32:
            return ToString(static_cast<const arrow::Time32Scalar&>(*scalar).value);
        case arrow::Type::TIME64:
            return ToString(static_cast<const arrow::Time64Scalar&>(*scalar).value);
        case arrow::Type::DURATION:
            return ToString(static_cast<const arrow::DurationScalar&>(*scalar).value);
        case arrow::Type::INTERVAL_MONTHS:
            return ToString(static_cast<const arrow::MonthIntervalScalar&>(*scalar).value);
        case arrow::Type::INTERVAL_DAY_TIME: {
            const auto& interval = static_cast<const arrow::DayTimeIntervalScalar&>(*scalar).value;
            return ToString(interval.days) + "d" + ToString(interval.milliseconds) + "ms";
        }
        default:
            return std::nullopt;
    }
}

std::optional<TString> GetPkCanonicalKey(const NArrow::TSimpleRow& row) {
    if (HasPkRowSchema(row)) {
        // Composite PK: use full serialized row so all components participate in ordering / intersections.
        if (row.GetSchema()->num_fields() > 1) {
            return row.GetData();
        }
        if (auto key = ScalarToCanonicalKey(row.GetScalar(0))) {
            return key;
        }
    }

    const TString display = GetPkDisplayLabel(row);
    if (!display) {
        return std::nullopt;
    }
    return display;
}

i64 LookupBoundaryIndex(const THashMap<TString, i64>& boundaryIndex, const std::optional<TString>& key) {
    if (!key) {
        return 0;
    }
    const auto it = boundaryIndex.find(*key);
    return it != boundaryIndex.end() ? it->second : 0;
}

void SerializePortionToJson(
    const NOlap::TPortionInfo& portion, const bool compressed, const THashMap<TString, i64>& boundaryIndex, NJson::TJsonValue& json)
{
    json.InsertValue("portionId", portion.GetPortionId());
    json.InsertValue("planStepMin", portion.RecordSnapshotMin().GetPlanStep());
    json.InsertValue("planStepMax", portion.RecordSnapshotMax().GetPlanStep());
    json.InsertValue("compactionLevel", portion.GetMeta().GetCompactionLevel());
    json.InsertValue("pkMinStr", GetPkDisplayLabel(portion.IndexKeyStart()));
    json.InsertValue("pkMaxStr", GetPkDisplayLabel(portion.IndexKeyEnd()));

    if (compressed) {
        const auto pkMin = GetPkCanonicalKey(portion.IndexKeyStart());
        const auto pkMax = GetPkCanonicalKey(portion.IndexKeyEnd());
        json.InsertValue("pkMin", LookupBoundaryIndex(boundaryIndex, pkMin));
        json.InsertValue("pkMax", LookupBoundaryIndex(boundaryIndex, pkMax));
    } else {
        json.InsertValue("pkMin", GetPk0NumericValue(portion.IndexKeyStart()).value_or(0.0));
        json.InsertValue("pkMax", GetPk0NumericValue(portion.IndexKeyEnd()).value_or(0.0));
    }
}

struct TPlanStepFilter {
    bool All = false;
    std::optional<ui64> FromMs;
    std::optional<ui64> ToMs;
};

constexpr ui64 DEFAULT_PLAN_STEP_WINDOW_MS = 3600 * 1000;
constexpr ui64 PLAN_STEP_TO_INF = std::numeric_limits<ui64>::max();

struct TPlanStepRange {
    ui64 From = 0;
    ui64 To = 0;
};

std::optional<ui64> ParsePlanStepMsParam(const TString& value) {
    if (!value) {
        return std::nullopt;
    }
    try {
        return std::stoull(value);
    } catch (...) {
        return std::nullopt;
    }
}

TPlanStepRange ComputeEffectivePlanStepRange(const std::vector<std::shared_ptr<NOlap::TPortionInfo>>& portions, const TPlanStepFilter& filter)
{
    if (portions.empty()) {
        return {};
    }

    ui64 minPlanStep = std::numeric_limits<ui64>::max();
    ui64 maxPlanStep = 0;
    for (const auto& portion : portions) {
        minPlanStep = std::min(minPlanStep, portion->RecordSnapshotMin().GetPlanStep());
        maxPlanStep = std::max(maxPlanStep, portion->RecordSnapshotMax().GetPlanStep());
    }

    if (filter.All) {
        return { minPlanStep, maxPlanStep };
    }

    TPlanStepRange range;
    if (filter.FromMs && filter.ToMs) {
        range.From = *filter.FromMs;
        range.To = *filter.ToMs;
        if (range.From > range.To) {
            std::swap(range.From, range.To);
        }
    } else if (filter.FromMs) {
        range.From = *filter.FromMs;
        range.To = PLAN_STEP_TO_INF;
    } else if (filter.ToMs) {
        range.From = minPlanStep;
        range.To = *filter.ToMs;
    } else {
        const ui64 nowMs = TInstant::Now().MilliSeconds();
        range.From = nowMs > DEFAULT_PLAN_STEP_WINDOW_MS ? nowMs - DEFAULT_PLAN_STEP_WINDOW_MS : 0;
        range.To = PLAN_STEP_TO_INF;
    }
    return range;
}

bool PortionOverlapsPlanStepWindow(const NOlap::TPortionInfo& portion, const ui64 windowStart, const ui64 windowEnd) {
    const ui64 planStepMin = portion.RecordSnapshotMin().GetPlanStep();
    const ui64 planStepMax = portion.RecordSnapshotMax().GetPlanStep();
    return planStepMax >= windowStart && planStepMin <= windowEnd;
}

void FilterPortionsByPlanStep(
    std::vector<std::shared_ptr<NOlap::TPortionInfo>>& portions, const TPlanStepFilter& filter, const TPlanStepRange& range)
{
    if (filter.All || portions.empty()) {
        return;
    }

    std::vector<std::shared_ptr<NOlap::TPortionInfo>> filtered;
    filtered.reserve(portions.size());
    for (const auto& portion : portions) {
        if (PortionOverlapsPlanStepWindow(*portion, range.From, range.To)) {
            filtered.emplace_back(portion);
        }
    }
    portions = std::move(filtered);
}

struct TPortionsLimitFilter {
    bool All = false;
    size_t Limit = 1000;
};

constexpr size_t DEFAULT_PORTIONS_LIMIT = 1000;

size_t ParsePortionsLimitParam(const TString& value) {
    if (!value) {
        return DEFAULT_PORTIONS_LIMIT;
    }
    try {
        const size_t limit = std::stoull(value);
        return limit > 0 ? limit : DEFAULT_PORTIONS_LIMIT;
    } catch (...) {
        return DEFAULT_PORTIONS_LIMIT;
    }
}

void LimitPortionsCount(std::vector<std::shared_ptr<NOlap::TPortionInfo>>& portions, const TPortionsLimitFilter& filter) {
    if (filter.All || portions.size() <= filter.Limit) {
        return;
    }

    Sort(portions, [](const auto& left, const auto& right) {
        const ui64 leftPlanStep = left->RecordSnapshotMax().GetPlanStep();
        const ui64 rightPlanStep = right->RecordSnapshotMax().GetPlanStep();
        if (leftPlanStep != rightPlanStep) {
            return leftPlanStep > rightPlanStep;
        }
        return left->GetPortionId() > right->GetPortionId();
    });
    portions.resize(filter.Limit);
}

NJson::TJsonValue CollectPortionsData(const NOlap::TColumnEngineForLogs& engine, const TInternalPathId pathId,
    const TPlanStepFilter& planStepFilter, const TPortionsLimitFilter& portionsLimitFilter)
{
    NJson::TJsonValue result = NJson::JSON_MAP;
    result.InsertValue("pathId", pathId.GetRawValue());

    const auto& granule = engine.GetGranuleVerified(pathId);

    const auto lastSchema = engine.GetVersionedIndex().GetLastSchema();
    if (!lastSchema) {
        result.InsertValue("error", "table schema is not available");
        return result;
    }
    const auto& pkSchema = lastSchema->GetIndexInfo().GetPrimaryKey();
    if (!HasPkSchema(pkSchema)) {
        result.InsertValue("error", "primary key schema is empty");
        return result;
    }

    std::vector<std::shared_ptr<NOlap::TPortionInfo>> activePortions;
    activePortions.reserve(granule.GetPortions().size());
    for (const auto& [_, portion] : granule.GetPortions()) {
        if (!portion->HasRemoveSnapshot()) {
            activePortions.emplace_back(portion);
        }
    }

    result.InsertValue("planStepAll", planStepFilter.All);
    result.InsertValue("portionsTotal", activePortions.size());

    const TPlanStepRange planStepRange = ComputeEffectivePlanStepRange(activePortions, planStepFilter);
    if (!activePortions.empty()) {
        result.InsertValue("planStepFrom", planStepRange.From);
        if (planStepRange.To == PLAN_STEP_TO_INF) {
            result.InsertValue("planStepToInf", true);
        } else {
            result.InsertValue("planStepTo", planStepRange.To);
        }
    }

    FilterPortionsByPlanStep(activePortions, planStepFilter, planStepRange);

    result.InsertValue("portionsLimitAll", portionsLimitFilter.All);
    result.InsertValue("portionsLimit", portionsLimitFilter.Limit);
    result.InsertValue("portionsAfterPlanStep", activePortions.size());

    LimitPortionsCount(activePortions, portionsLimitFilter);

    const auto pk0Field = pkSchema->field(0);
    // Multi-column PK cannot be projected onto the first column alone without false overlaps;
    // always use an ordinal axis built from full IndexKeyStart/End.
    const bool compressed = pkSchema->num_fields() > 1 || UsesCompressedPkView(pk0Field->type()->id());

    result.InsertValue("pk0ArrowType", pk0Field->type()->ToString());
    result.InsertValue("pk0Name", pk0Field->name());
    result.InsertValue("pkColumnCount", pkSchema->num_fields());
    {
        NJson::TJsonValue pkNamesJson = NJson::JSON_ARRAY;
        NJson::TJsonValue pkTypesJson = NJson::JSON_ARRAY;
        for (int i = 0; i < pkSchema->num_fields(); ++i) {
            pkNamesJson.AppendValue(pkSchema->field(i)->name());
            pkTypesJson.AppendValue(pkSchema->field(i)->type()->ToString());
        }
        result.InsertValue("pkNames", pkNamesJson);
        result.InsertValue("pkTypes", pkTypesJson);
    }
    result.InsertValue("compressed", compressed);
    result.InsertValue("pk0Temporal", IsTemporalPkType(pk0Field->type()->id()));

    THashMap<TString, i64> boundaryIndex;
    if (compressed) {
        THashMap<TString, NArrow::TSimpleRow> boundaryRepresentatives;
        THashMap<TString, TString> boundaryDisplayLabels;
        for (const auto& portion : activePortions) {
            for (const auto& boundaryRow : { portion->IndexKeyStart(), portion->IndexKeyEnd() }) {
                if (const auto key = GetPkCanonicalKey(boundaryRow)) {
                    boundaryRepresentatives.try_emplace(*key, boundaryRow);
                    const TString displayLabel = GetPkDisplayLabel(boundaryRow);
                    boundaryDisplayLabels.try_emplace(*key, displayLabel ? displayLabel : *key);
                }
            }
        }
        TVector<TString> labels;
        labels.reserve(boundaryRepresentatives.size());
        for (const auto& [key, _] : boundaryRepresentatives) {
            labels.emplace_back(key);
        }
        Sort(labels, [&](const TString& left, const TString& right) {
            const auto& leftRow = boundaryRepresentatives.at(left);
            const auto& rightRow = boundaryRepresentatives.at(right);
            if (HasPkRowSchema(leftRow) && HasPkRowSchema(rightRow)) {
                return leftRow < rightRow;
            }
            return left < right;
        });
        NJson::TJsonValue labelsJson = NJson::JSON_ARRAY;
        for (size_t i = 0; i < labels.size(); ++i) {
            boundaryIndex.emplace(labels[i], (i64)i);
            labelsJson.AppendValue(boundaryDisplayLabels.at(labels[i]));
        }
        result.InsertValue("pkLabels", labelsJson);
    }

    NJson::TJsonValue portionsJson = NJson::JSON_ARRAY;
    ui64 maxCompactionLevel = 0;
    for (const auto& portion : activePortions) {
        NJson::TJsonValue portionJson = NJson::JSON_MAP;
        SerializePortionToJson(*portion, compressed, boundaryIndex, portionJson);
        portionsJson.AppendValue(portionJson);
        maxCompactionLevel = std::max(maxCompactionLevel, (ui64)portion->GetMeta().GetCompactionLevel());
    }
    result.InsertValue("portions", portionsJson);
    result.InsertValue("maxCompactionLevel", maxCompactionLevel);
    result.InsertValue("portionsCount", portionsJson.GetArray().size());
    return result;
}

}   // namespace

class TTxMonitoring: public TTransactionBase<TColumnShard> {
public:
    TTxMonitoring(TColumnShard* self, const NMon::TEvRemoteHttpInfo::TPtr& ev)
        : TBase(self)
        , HttpInfoEvent(ev)
    {
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override;
    void Complete(const TActorContext& ctx) override;
    //TTxType GetTxType() const override { return TXTYPE_INIT; }

private:
    NMon::TEvRemoteHttpInfo::TPtr HttpInfoEvent;
    NJson::TJsonValue JsonReport = NJson::JSON_MAP;
    TString CutHistoryReport;
    TString RenderCompactionPage();
    TString RenderMainPage();
    TString RenderPortionsPage();
    TString RenderCutHistoryPage();
};

inline TString TEscapeHtml(const TString& in) {
    TString out;
    out.reserve(in.size());
    for (char c : in) {
        switch (c) {
            case '<':
                out += "&lt;";
                break;
            case '>':
                out += "&gt;";
                break;
            case '&':
                out += "&amp;";
                break;
            case '\'':
                out += "&#39;";
                break;
            case '\"':
                out += "&#34;";
                break;
            default:
                out += c;
                break;
        }
    }

    return out;
}

TString EscapeJsString(const TString& in) {
    TString out;
    out.reserve(in.size());
    for (char c : in) {
        switch (c) {
            case '\\':
                out += "\\\\";
                break;
            case '\'':
                out += "\\'";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            default:
                out += c;
                break;
        }
    }
    return out;
}

// Same idea as /trace probes UI: create ad-hoc session via mode=new&timeout=... so Cleaner binds
// timeout to the session. mode=log alone only keeps ad-hoc traces for 1 minute.
constexpr ui32 LwTraceSessionTimeoutSec = 30 * 60;

TString LwTraceAdHocId(const TString& provider, const TString& probe) {
    return TStringBuilder() << "." << provider << "." << probe << ".alsrt100000";
}

TString RenderLwTraceCreateUrl(ui32 nodeId) {
    return TStringBuilder() << "/node/" << nodeId << "/trace?mode=new&timeout=" << LwTraceSessionTimeoutSec;
}

TString RenderLwTraceShardLogUrl(const TString& provider, const TString& probe, ui64 tabletId, ui32 nodeId) {
    const TString traceId = LwTraceAdHocId(provider, probe);
    return TStringBuilder() << "/node/" << nodeId << "/trace?mode=log&id=" << traceId << "&f=tabletId=" << tabletId;
}

TString RenderLwTraceStartScript() {
    // Creates the lwtrace session (binds timeout), then opens the log URL — like redirectPost on /trace.
    return R"(<script>
function startColumnShardLwTrace(createUrl, traceId, logUrl) {
    var body = new URLSearchParams();
    body.set('id', traceId);
    fetch(createUrl, {method: 'POST', body: body, credentials: 'same-origin'})
        .finally(function() { window.location.href = logUrl; });
    return false;
}
function ensureColumnShardLwTrace(createUrl, traceId, onReady) {
    var body = new URLSearchParams();
    body.set('id', traceId);
    fetch(createUrl, {method: 'POST', body: body, credentials: 'same-origin'})
        .finally(onReady);
}
</script>)";
}

TString RenderLwTraceStartLink(const TString& createUrl, const TString& traceId, const TString& logUrl, const TString& title)
{
    return TStringBuilder() << "<a href=\"" << TEscapeHtml(logUrl) << "\" onclick=\"return startColumnShardLwTrace('"
                            << EscapeJsString(createUrl) << "', '" << EscapeJsString(traceId) << "', '" << EscapeJsString(logUrl) << "');\">"
                            << TEscapeHtml(title) << "</a>";
}

TString RenderLwTraceShardLinks(
    const TString& vizPage, const TString& provider, const TString& probe, ui64 tabletId, ui32 nodeId, const TString& title)
{
    const TString tabletIdStr = ToString(tabletId);
    const TString traceId = LwTraceAdHocId(provider, probe);
    const TString createUrl = RenderLwTraceCreateUrl(nodeId);
    const TString logUrl = RenderLwTraceShardLogUrl(provider, probe, tabletId, nodeId);
    const TString safeTitle = TEscapeHtml(title);
    const TString safeVizPage = TEscapeHtml(vizPage);
    TStringStream html;
    html << "<a href=\"app?page=" << safeVizPage << "&amp;TabletID=" << tabletIdStr << "\">" << safeTitle << "</a>";
    html << " | ";
    html << RenderLwTraceStartLink(createUrl, traceId, logUrl, title + " (text)");
    return html.Str();
}

TString RenderScanTracesPage(ui64 tabletId, ui32 nodeId) {
    const TString nodeIdStr = ToString(nodeId);
    const TString tabletIdStr = ToString(tabletId);
    const TString traceId = LwTraceAdHocId("YDB_CS_SCAN", "StartScan");
    const TString createUrl = RenderLwTraceCreateUrl(nodeId);
    const TString logUrl = RenderLwTraceShardLogUrl("YDB_CS_SCAN", "StartScan", tabletId, nodeId);
    TStringStream html;
    html << "<h3>Traces for all scans on shard</h3>";
    html << "<p>Trace source: " << RenderLwTraceStartLink(createUrl, traceId, logUrl, logUrl) << "</p>";
    html << "<p><a href=\"app?TabletID=" << tabletIdStr << "\">Back</a></p>";
    html << RenderLwTraceStartScript();
    html << "<script language=\"javascript\" type=\"text/javascript\" src=\"/node/" << nodeIdStr
         << "/columnshard/plotly-2.35.2.min.js\"></script>";
    html << "<script language=\"javascript\" type=\"text/javascript\" src=\"/node/" << nodeIdStr << "/columnshard/scan-trace-viz.js\"></script>";
    html << "<div id=\"scan-trace-viz\" style=\"width:100%;\"></div>";
    html << "<script>ensureColumnShardLwTrace('" << EscapeJsString(createUrl) << "', '" << EscapeJsString(traceId)
         << "', function() { renderScanTraceVisualization('" << EscapeJsString(logUrl) << "', 'scan-trace-viz'); });</script>";
    return html.Str();
}

bool FillCutHistoryMonitoringReport(NTabletFlatExecutor::TTransactionContext& txc, TString& report) {
    report.clear();
    using T = Schema::CutHistoryRequests;
    NIceDb::TNiceDb db(txc.DB);
    auto row = db.Table<T>().Range().Select<T::RequestsProto>();
    if (!row.IsReady()) {
        return false;
    }
    while (!row.EndOfSet()) {
        NKikimrTxColumnShard::TCutHistoryRequests requests;
        Y_ABORT_UNLESS(requests.ParseFromString(row.GetValue<T::RequestsProto>()));
        for (const auto& request : requests.GetRequests()) {
            report += TStringBuilder() << "<tr>"
                                       << "<td>" << request.GetTabletID() << "</td>"
                                       << "<td>" << request.GetChannel() << "</td>"
                                       << "<td>" << request.GetGroupID() << "</td>"
                                       << "<td>" << request.GetFromGeneration() << "</td>"
                                       << "<td>" << request.GetToGeneration() << "</td>"
                                       << "<td>" << TInstant::MicroSeconds(request.GetTimestampUs()).ToString() << "</td>"
                                       << "<td>" << TEscapeHtml(NActors::ActorIdFromProto(request.GetRecipient()).ToString()) << "</td>"
                                       << "<td>" << request.GetSendingGeneration() << "</td>"
                                       << "</tr>";
        }
        if (!row.Next()) {
            return false;
        }
    }
    return true;
}

bool TTxMonitoring::Execute(TTransactionContext& txc, const TActorContext&) {
    if (HttpInfoEvent->Get()->Cgi().Get("page") == "cuthistory") {
        return FillCutHistoryMonitoringReport(txc, CutHistoryReport);
    }
    return Self->TablesManager.FillMonitoringReport(txc, JsonReport["tables_manager"]);
}

template <typename T>
void TPrintErrorTable(TStringStream& html, THashMap<TString, std::queue<T>> errors, const std::string& errorType) {
    html << R"(
        <style>
            .error-table {
                border-collapse: collapse;
                width: 100%;
                margin-bottom: 1em;
                font-family: Arial, sans-serif;
            }
            .error-table th,
            .error-table td {
                border: 1px solid #ddd;
                padding: 8px;
                word-break: break-all;
                text-align: left;
                vertical-align: top;
            }
            .error-table th {
                background-color: #f2f2f2;
                font-weight: bold;
            }
            .error-table tr:nth-child(even) {
                background-color: #fafafa;
            }
            .error-table tr:hover {
                background-color: #f4f8ff;
            }
        </style>
    )";

    if (errors.empty()) {
        html << "No " << errorType << " errors<br />";
    } else {
        html << "<b>" << errorType << " errors:</b><br />";
        html << "<table class='error-table'>"
                "<tr><th>Tier</th><th>Time</th><th>Error</th></tr>";

        for (auto [tier, queue] : errors) {
            while (!queue.empty()) {
                const auto& element = queue.front();
                html << "<tr>"
                     << "<td>" << TEscapeHtml(tier) << "</td>"
                     << "<td>" << element.Time.ToString() << "</td>"
                     << "<td style=\"max-width:420px;\">" << TEscapeHtml(element.Reason) << "</td>"
                     << "</tr>";
                queue.pop();
            }
        }

        html << "</table><br />";
    }
}

TString TTxMonitoring::RenderMainPage() {
    const auto& cgi = HttpInfoEvent->Get()->Cgi();
    std::map<std::pair<ui64, ui64>, NJson::TJsonValue> schemaVersions;
    for (const auto& item : JsonReport["tables_manager"]["schema_versions"].GetArray()) {
        auto& schemaVersion = schemaVersions[std::make_pair<ui64, ui64>(item["SinceStep"].GetInteger(), item["SinceTxId"].GetInteger())];
        schemaVersion = item;
    }
    size_t countVersions = std::min(size_t(10), schemaVersions.size());
    if (const auto& countVersionsParam = cgi.Get("CountVersions")) {
        try {
            countVersions = std::min(size_t(std::stoul(countVersionsParam)), schemaVersions.size());
        } catch (...) {
            // nothing, use default value
        }
    }
    JsonReport["tables_manager"].EraseValue("schema_versions");
    TStringStream html;
    html << "<h3>Special Values</h3>";
    html << "<b>CurrentSchemeShardId:</b> " << Self->CurrentSchemeShardId << "<br />";
    html << "<b>ProcessingParams:</b> " << Self->ProcessingParams.value_or(NKikimrSubDomains::TProcessingParams{}).ShortDebugString()
         << "<br />";
    const auto lastPlannedSnapshot = Self->GetSnapshotOrdering().GetLastPlannedSnapshot();
    html << "<b>LastPlannedStep:</b> " << lastPlannedSnapshot.GetPlanStep() << "<br />";
    html << "<b>LastPlannedTxId :</b> " << lastPlannedSnapshot.GetTxId() << "<br />";
    html << "<b>LastSchemaSeqNoGeneration :</b> " << Self->LastSchemaSeqNo.Generation << "<br />";
    html << "<b>LastSchemaSeqNoRound :</b> " << Self->LastSchemaSeqNo.Round << "<br />";
    html << "<b>LastExportNumber :</b> " << Self->LastExportNo << "<br />";
    if (const auto& tabletPathId = Self->TablesManager.GetTabletPathIdOptional()) {
        html << "<b>SchemeShardLocalPathId :</b> " << tabletPathId->SchemeShardLocalPathId << "<br />";
        html << "<b>InternalPathId :</b> " << tabletPathId->InternalPathId << "<br />";
    } else {
        html << "<b>SchemeShardLocalPathId :</b> " << "None" << "<br />";
        html << "<b>InternalPathId :</b> " << "None" << "<br />";
    }
    html << "<b>Table/Store Path :</b> " << Self->OwnerPath << "<br />";
    const auto lastCompletedTx = Self->GetSnapshotOrdering().GetLastCompletedTx();
    html << "<b>LastCompletedStep :</b> " << lastCompletedTx.GetPlanStep() << "<br />";
    html << "<b>LastCompletedTxId :</b> " << lastCompletedTx.GetTxId() << "<br />";
    html << "<b>LastNormalizerSequentialId :</b> " << Self->NormalizerController.GetLastSavedNormalizerId() << "<br />";
    html << "<b>SubDomainLocalPathId :</b> " << Self->SpaceWatcher->SubDomainPathId.value_or(0) << "<br />";
    html << "<b>SubDomainOutOfSpace :</b> " << Self->SpaceWatcher->SubDomainOutOfSpace << "<br />";
    html << "<b>SubDomainSmallBlobsQuotaExceeded :</b> " << Self->SpaceWatcher->SubDomainSmallBlobsQuotaExceeded << "<br />";
    html << "<h3>Tables Manager</h3>";
    html << "<h4>Status</h4>";
    html << "<pre>" << JsonReport << "</pre><br />";
    html << "<h4>Top " << countVersions << " of " << schemaVersions.size() << " Versions</h4>";
    size_t counter = 0;
    for (const auto& [_, schemaVersion] : schemaVersions) {
        html << counter;
        html << "<pre>" << schemaVersion << "</pre><br />";
        if (++counter == countVersions) {
            break;
        }
    }

    html << "<h3><a href=\"app?page=compaction&TabletID=" << cgi.Get("TabletID") << "\"> Compaction </a></h3>";
    html << "<h3><a href=\"app?page=scan&TabletID=" << cgi.Get("TabletID") << "\"> Scan </a></h3>";
    html << "<h3><a href=\"app?page=portions&TabletID=" << TEscapeHtml(cgi.Get("TabletID")) << "\"> Portions </a></h3>";
    html << "<h3><a href=\"app?page=cuthistory&amp;TabletID=" << TEscapeHtml(cgi.Get("TabletID")) << "\"> CutHistory </a></h3>";
    html << "<h3><a href=\"app?page=localdb_backup&amp;TabletID=" << TEscapeHtml(cgi.Get("TabletID")) << "\"> Local DB backup (S3) </a></h3>";
    html << RenderLwTraceStartScript();
    html << "<h3>" << RenderLwTraceShardLinks("scan_traces", "YDB_CS_SCAN", "StartScan", Self->TabletID(), Self->SelfId().NodeId(),
                          "Traces for all scans on shard")
         << "</h3>";
    {
        const ui32 nodeId = Self->SelfId().NodeId();
        const TString traceId = LwTraceAdHocId("YDB_CS", "StartWrite");
        const TString createUrl = RenderLwTraceCreateUrl(nodeId);
        const TString logUrl = RenderLwTraceShardLogUrl("YDB_CS", "StartWrite", Self->TabletID(), nodeId);
        html << "<h3>" << RenderLwTraceStartLink(createUrl, traceId, logUrl, "Traces for all writes on shard") << "</h3>";
    }
    {
        const ui32 nodeId = Self->SelfId().NodeId();
        const TString traceId = LwTraceAdHocId("YDB_CS_DATA_SOURCE", "StartSourceProcessing");
        const TString createUrl = RenderLwTraceCreateUrl(nodeId);
        const TString logUrl = RenderLwTraceShardLogUrl("YDB_CS_DATA_SOURCE", "StartSourceProcessing", Self->TabletID(), nodeId);
        html << "<h3>" << RenderLwTraceStartLink(createUrl, traceId, logUrl, "Traces for all portions on shard") << "</h3>";
    }

    html << "<h3>Tiering Errors</h3>";
    auto readErrors = Self->Counters.GetEvictionCounters().TieringErrors->GetAllReadErrors();
    auto writeErrors = Self->Counters.GetEvictionCounters().TieringErrors->GetAllWriteErrors();

    TPrintErrorTable(html, readErrors, "read");
    TPrintErrorTable(html, writeErrors, "write");

    return html.Str();
}

TString TTxMonitoring::RenderCutHistoryPage() {
    TStringStream html;
    const auto& cgi = HttpInfoEvent->Get()->Cgi();
    html << "<a href=\"app?TabletID=" << TEscapeHtml(cgi.Get("TabletID")) << "\">ColumnShard</a>";
    HTML(html) {
        H3_CLASS("") {
            html << "Persisted CutHistory request intents (latest " << CutHistoryJournalLimit
                 << " request sets; Hive confirmation is not tracked)";
        }
        TABLE_CLASS("table table-bordered table-striped") {
            TABLEHEAD() {
                html << "<tr><th>Tablet ID</th><th>Channel</th><th>Group ID</th>"
                        "<th>From generation (inclusive)</th><th>To generation (exclusive)</th>"
                        "<th>Recorded at (UTC)</th><th>Recipient</th><th>Sending generation</th></tr>";
            }
            TABLEBODY() {
                html << CutHistoryReport;
            }
        }
    }

    return html.Str();
}

TString TTxMonitoring::RenderCompactionPage() {
    TStringStream html;
    const auto& cgi = HttpInfoEvent->Get()->Cgi();
    auto engine = Self->TablesManager.GetPrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>();
    for (auto [tableId, _] : Self->TablesManager.GetTables()) {
        html << "<h3>TableId : " << tableId << "</h3>";
        auto& compaction = engine.GetGranuleVerified(tableId).GetOptimizerPlanner();
        auto json = compaction.SerializeToJsonVisual();
        html << "<pre>";
        NJson::WriteJson(&html, &json, true, true, true);
        html << "</pre>";
    }
    return html.Str();
}

TString TTxMonitoring::RenderPortionsPage() {
    const auto& cgi = HttpInfoEvent->Get()->Cgi();
    const TString tabletId = cgi.Get("TabletID");
    const bool jsonOnly = cgi.Has("format") && cgi.Get("format") == "json";

    auto engine = Self->TablesManager.GetPrimaryIndexAsVerified<NOlap::TColumnEngineForLogs>();
    const auto& tables = Self->TablesManager.GetTables();

    TInternalPathId selectedPathId;
    if (cgi.Has("pathId")) {
        try {
            selectedPathId = TInternalPathId::FromRawValue(std::stoull(cgi.Get("pathId")));
        } catch (...) {
            // use default
        }
    }
    if (!selectedPathId && tables.size() == 1) {
        selectedPathId = tables.begin()->first;
    }

    TPlanStepFilter planStepFilter;
    planStepFilter.All = cgi.Has("planStepAll");
    if (!planStepFilter.All) {
        planStepFilter.FromMs = ParsePlanStepMsParam(cgi.Get("planStepFrom"));
        planStepFilter.ToMs = ParsePlanStepMsParam(cgi.Get("planStepTo"));
    }

    TPortionsLimitFilter portionsLimitFilter;
    portionsLimitFilter.All = cgi.Has("portionsLimitAll");
    if (!portionsLimitFilter.All) {
        portionsLimitFilter.Limit = ParsePortionsLimitParam(cgi.Get("portionsLimit"));
    }

    NJson::TJsonValue data = NJson::JSON_MAP;
    if (selectedPathId && tables.find(selectedPathId) != tables.end()) {
        data = CollectPortionsData(engine, selectedPathId, planStepFilter, portionsLimitFilter);
    }

    if (jsonOnly) {
        TStringStream json;
        NJson::WriteJson(&json, &data, true, true, true);
        return json.Str();
    }

    TStringStream html;
    html << R"(
        <style>
            .portions-form label { margin-right: 0.5em; }
            .portions-form input, .portions-form select { margin-right: 1em; }
            .portions-form input.inactive { opacity: 0.5; }
            .portions-form-row { margin-bottom: 0.6em; }
            .portions-canvas { border: 1px solid #ccc; max-width: 100%; margin-bottom: 1em; }
            .portions-error { color: #a00; }
            .portions-info { color: #444; margin-bottom: 0.5em; }
        </style>
        <h3>Portions visualization</h3>
        <p>Visualize all portions for the selected table.</p>
        <form class="portions-form" method="get" action="app">
            <input type="hidden" name="page" value="portions" />
            <input type="hidden" name="TabletID" value=")"
         << TEscapeHtml(tabletId) << R"(" />
            <div class="portions-form-row">
                <label>Table pathId:</label>
                <select name="pathId">)";
    for (const auto& [pathId, _] : tables) {
        html << "<option value=\"" << pathId.GetRawValue() << "\"";
        if (pathId == selectedPathId) {
            html << " selected";
        }
        html << ">" << pathId.GetRawValue() << "</option>";
    }
    html << R"(</select>
            </div>
            <div class="portions-form-row">
                <label>Plan step from:</label>
                <input type="datetime-local" id="planStepFromLocal" />
                <input type="hidden" name="planStepFrom" id="planStepFrom" />
                <label>to:</label>
                <input type="datetime-local" id="planStepToLocal" title="empty = infinity" />
                <input type="hidden" name="planStepTo" id="planStepTo" />
                <label><input type="checkbox" name="planStepAll" id="planStepAll" value="1")";
    if (planStepFilter.All) {
        html << " checked";
    }
    html << R"( /> All range</label>
            </div>
            <div class="portions-form-row">
                <label>Portion limit:</label>
                <input type="number" name="portionsLimit" id="portionsLimit" min="1" value=")"
         << portionsLimitFilter.Limit << R"(" />
                <label><input type="checkbox" name="portionsLimitAll" id="portionsLimitAll" value="1")";
    if (portionsLimitFilter.All) {
        html << " checked";
    }
    html << R"( /> No portion limit</label>
            </div>
            <div class="portions-form-row">
                <button type="submit">Visualize</button>
            </div>
        </form>
        <script>
        (function() {
            const allRange = document.getElementById('planStepAll');
            const fromLocal = document.getElementById('planStepFromLocal');
            const toLocal = document.getElementById('planStepToLocal');
            const fromHidden = document.getElementById('planStepFrom');
            const toHidden = document.getElementById('planStepTo');
            const form = allRange.closest('form');
            const portionsLimitAll = document.getElementById('portionsLimitAll');
            const portionsLimit = document.getElementById('portionsLimit');

            function msToDatetimeLocal(ms) {
                const d = new Date(ms);
                const pad = (n) => String(n).padStart(2, '0');
                return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate())
                    + 'T' + pad(d.getHours()) + ':' + pad(d.getMinutes());
            }

            function datetimeLocalToMs(value) {
                if (!value) {
                    return '';
                }
                return String(new Date(value).getTime());
            }

            function syncPlanStepRangeState() {
                const inactive = allRange.checked;
                fromLocal.classList.toggle('inactive', inactive);
                toLocal.classList.toggle('inactive', inactive);
            }

            function syncPortionsLimitState() {
                portionsLimit.classList.toggle('inactive', portionsLimitAll.checked);
            }

            allRange.addEventListener('change', syncPlanStepRangeState);
            portionsLimitAll.addEventListener('change', syncPortionsLimitState);
            form.addEventListener('submit', function() {
                if (allRange.checked) {
                    fromHidden.value = '';
                    toHidden.value = '';
                    return;
                }
                fromHidden.value = datetimeLocalToMs(fromLocal.value);
                toHidden.value = datetimeLocalToMs(toLocal.value);
            });

            syncPlanStepRangeState();
            syncPortionsLimitState();
            window.initPlanStepRangeInputs = function(fromMs, toMs, toInf) {
                if (fromMs !== undefined && fromMs !== null) {
                    fromLocal.value = msToDatetimeLocal(fromMs);
                    fromHidden.value = String(fromMs);
                }
                if (toInf) {
                    toLocal.value = '';
                    toHidden.value = '';
                } else if (toMs !== undefined && toMs !== null) {
                    toLocal.value = msToDatetimeLocal(toMs);
                    toHidden.value = String(toMs);
                }
            };
        })();
        </script>
        <div id="portions-status" class="portions-info"></div>
        <h4>Column table portions</h4>
        <canvas id="portions-chart" class="portions-canvas" width="900" height="400"></canvas>
        <h4>Portion intersections</h4>
        <canvas id="portions-intersections" class="portions-canvas" width="900" height="200"></canvas>
        <script type="application/json" id="portions-data">)";
    WriteJsonForHtmlScript(html, data);
    html << R"(</script>
        <script>
        (function() {
            const data = JSON.parse(document.getElementById('portions-data').textContent);

            function levelColor(level, maxLevel) {
                if (level === 0) return 'rgba(255, 0, 0, 0.5)';
                if (level === maxLevel) return 'rgba(0, 180, 0, 0.5)';
                return 'rgba(0, 0, 255, 0.5)';
            }

            function pkToX(pk, xMin, xMax, width, padding) {
                return padding + (pk - xMin) / (xMax - xMin) * width;
            }

            function planStepToY(planStep, yMin, yMax, height, padding) {
                return padding + height - (planStep - yMin) / (yMax - yMin) * height;
            }

            function formatPkSchema() {
                const names = data.pkNames || [];
                const types = data.pkTypes || [];
                if (names.length) {
                    const parts = [];
                    for (let i = 0; i < names.length; ++i) {
                        parts.push(names[i] + (types[i] ? ': ' + types[i] : ''));
                    }
                    return parts.join(', ');
                }
                return (data.pk0Name || '') + ', ' + (data.pk0ArrowType || '');
            }

            function formatPk(pk, portions, pkLabels) {
                if (pkLabels && pkLabels.length) {
                    const idx = Math.round(pk);
                    if (idx >= 0 && idx < pkLabels.length) {
                        return pkLabels[idx];
                    }
                }
                if (portions && portions.length) {
                    for (const p of portions) {
                        if (p.pkMin === pk && p.pkMinStr) {
                            return p.pkMinStr;
                        }
                        if (p.pkMax === pk && p.pkMaxStr) {
                            return p.pkMaxStr;
                        }
                    }
                }
                return String(pk);
            }

            function formatPlanStep(planStep) {
                return new Date(planStep).toISOString();
            }

            function textWidth(ctx, text) {
                return ctx.measureText(text).width;
            }

            function drawCenteredBarLabel(ctx, text, x, barW, barTop, barH) {
                const tw = textWidth(ctx, text);
                const fitsInside = barW >= tw + 4 && barH >= 14;
                ctx.textAlign = 'center';
                ctx.textBaseline = fitsInside ? 'middle' : 'bottom';
                const textY = fitsInside ? barTop + barH / 2 : barTop - 3;
                ctx.fillText(text, x + barW / 2, textY);
                ctx.textAlign = 'left';
                ctx.textBaseline = 'alphabetic';
            }

            function* generateIntersectionData(ranges) {
                const points = [];
                for (const [minPk, maxPk] of ranges) {
                    points.push([minPk, 1]);
                    points.push([maxPk, -1]);
                }
                if (!points.length) {
                    return;
                }
                points.sort((a, b) => a[0] !== b[0] ? a[0] - b[0] : b[1] - a[1]);
                let cur = points[0][1];
                let prevPk = points[0][0];
                let prevClosed = false;
                let lastUsedPk = prevPk;
                for (let i = 1; i < points.length; ++i) {
                    const [pk, delta] = points[i];
                    if (pk !== prevPk) {
                        if (cur > 1) {
                            yield [lastUsedPk, pk - lastUsedPk, cur - 1];
                        }
                        lastUsedPk = pk;
                    } else if (delta < 0 && !prevClosed) {
                        lastUsedPk = pk;
                        if (Number.isInteger(lastUsedPk)) {
                            lastUsedPk += 1;
                        }
                        if (cur > 1) {
                            yield [prevPk, lastUsedPk - prevPk, cur - 1];
                        }
                    }
                    cur += delta;
                    prevPk = pk;
                    prevClosed = delta < 0;
                }
            }

            function drawIntersections(canvas, portions, pkLabels) {
                const ctx = canvas.getContext('2d');
                const paddingTop = 50;
                const paddingBottom = 50;
                ctx.clearRect(0, 0, canvas.width, canvas.height);

                if (!portions.length) {
                    return;
                }

                const ranges = portions.map(p => [p.pkMin, p.pkMax]);
                const intersections = [...generateIntersectionData(ranges)];
                let maxIntersections = 0;
                for (const [_, __, n] of intersections) {
                    maxIntersections = Math.max(maxIntersections, n);
                }

                let pkMin = portions[0].pkMin;
                let pkMax = portions[0].pkMax;
                for (const p of portions) {
                    pkMin = Math.min(pkMin, p.pkMin);
                    pkMax = Math.max(pkMax, p.pkMax);
                }
                const pkDx = pkMax - pkMin || 1;
                pkMin -= 0.05 * pkDx;
                pkMax += 0.05 * pkDx;

                const actualPkMin = Math.min(...portions.map(p => p.pkMin));
                const actualPkMax = Math.max(...portions.map(p => p.pkMax));
                const bottomLeftLabel = formatPk(actualPkMin, portions, pkLabels);
                const bottomRightLabel = formatPk(actualPkMax, portions, pkLabels);
                ctx.font = '11px sans-serif';
                let maxYLabelWidth = 0;
                for (let tick = 1; tick <= maxIntersections; ++tick) {
                    maxYLabelWidth = Math.max(maxYLabelWidth, textWidth(ctx, String(tick)));
                }
                const paddingLeft = Math.max(50, maxYLabelWidth + 16);
                const paddingRight = Math.max(50, textWidth(ctx, bottomRightLabel) + 10);
                const width = canvas.width - paddingLeft - paddingRight;
                const height = canvas.height - paddingTop - paddingBottom;

                ctx.strokeStyle = '#ddd';
                ctx.strokeRect(paddingLeft, paddingTop, width, height);

                if (!intersections.length || maxIntersections === 0) {
                    ctx.fillStyle = '#666';
                    ctx.fillText('No overlapping PK ranges', paddingLeft, paddingTop + 20);
                    return;
                }

                const yMax = maxIntersections * 1.1 + 1;
                ctx.fillStyle = '#666';
                for (let tick = 1; tick <= maxIntersections; ++tick) {
                    const y = paddingTop + height - (tick / yMax) * height;
                    ctx.strokeStyle = '#eee';
                    ctx.beginPath();
                    ctx.moveTo(paddingLeft, y);
                    ctx.lineTo(paddingLeft + width, y);
                    ctx.stroke();
                    ctx.fillStyle = '#666';
                    ctx.textAlign = 'right';
                    ctx.fillText(String(tick), paddingLeft - 8, y + 4);
                    ctx.textAlign = 'left';
                }

                for (const [pk, w, n] of intersections) {
                    const x = pkToX(pk, pkMin, pkMax, width, paddingLeft);
                    const barW = Math.max(1, pkToX(pk + w, pkMin, pkMax, width, paddingLeft) - x);
                    const barH = (n / yMax) * height;
                    const barTop = paddingTop + height - barH;
                    ctx.fillStyle = 'rgba(100, 100, 200, 0.6)';
                    ctx.strokeStyle = 'black';
                    ctx.setLineDash([4, 2]);
                    ctx.fillRect(x, barTop, barW, barH);
                    ctx.strokeRect(x, barTop, barW, barH);
                    ctx.setLineDash([]);
                    ctx.fillStyle = '#111';
                    drawCenteredBarLabel(ctx, String(n), x, barW, barTop, barH);
                }

                ctx.fillStyle = '#333';
                ctx.font = '12px sans-serif';
                ctx.save();
                ctx.translate(Math.min(15, paddingLeft / 3), paddingTop + height / 2);
                ctx.rotate(-Math.PI / 2);
                ctx.fillText('intersection count', 0, 0);
                ctx.restore();
                ctx.fillStyle = '#666';
                ctx.font = '11px sans-serif';
                ctx.fillText(bottomLeftLabel, paddingLeft, paddingTop + height + 20);
                ctx.textAlign = 'right';
                ctx.fillText(bottomRightLabel, paddingLeft + width, paddingTop + height + 20);
                ctx.textAlign = 'left';
            }

            function drawPortions(canvas, portions, maxLevel, pkLabels, compressed) {
                const ctx = canvas.getContext('2d');
                const paddingTop = 50;
                const paddingBottom = 50;
                ctx.clearRect(0, 0, canvas.width, canvas.height);

                if (!portions.length) {
                    ctx.fillStyle = '#666';
                    ctx.fillText('No portions', 50, 70);
                    return;
                }

                let pkMin = portions[0].pkMin;
                let pkMax = portions[0].pkMax;
                let planMin = portions[0].planStepMin;
                let planMax = portions[0].planStepMax;
                for (const p of portions) {
                    pkMin = Math.min(pkMin, p.pkMin);
                    pkMax = Math.max(pkMax, p.pkMax);
                    planMin = Math.min(planMin, p.planStepMin);
                    planMax = Math.max(planMax, p.planStepMax);
                }
                const pkDx = pkMax - pkMin || 1;
                const planDy = planMax - planMin || 1;
                pkMin -= 0.05 * pkDx;
                pkMax += 0.05 * pkDx;
                planMin -= 0.05 * planDy;
                planMax += 0.05 * planDy;

                const actualPkMin = Math.min(...portions.map(p => p.pkMin));
                const actualPkMax = Math.max(...portions.map(p => p.pkMax));
                const bottomLeftLabel = formatPk(actualPkMin, portions, pkLabels);
                const bottomRightLabel = formatPk(actualPkMax, portions, pkLabels);
                const planMinLabel = formatPlanStep(planMin);
                const planMaxLabel = formatPlanStep(planMax);
                ctx.font = '11px sans-serif';
                const paddingLeft = Math.max(
                    50,
                    Math.max(textWidth(ctx, planMinLabel), textWidth(ctx, planMaxLabel)) + 12
                );
                const paddingRight = Math.max(50, textWidth(ctx, bottomRightLabel) + 10);
                const width = canvas.width - paddingLeft - paddingRight;
                const height = canvas.height - paddingTop - paddingBottom;

                ctx.strokeStyle = '#ddd';
                ctx.strokeRect(paddingLeft, paddingTop, width, height);
                ctx.fillStyle = '#333';
                const pkViewSuffix = compressed ? ', compressed' : '';
                const pkAxisLabel = 'pk (' + formatPkSchema() + pkViewSuffix + ')';
                ctx.fillText(pkAxisLabel, paddingLeft, paddingTop - 10);
                ctx.save();
                ctx.translate(Math.min(15, paddingLeft / 3), paddingTop + height / 2);
                ctx.rotate(-Math.PI / 2);
                ctx.fillText('plan_step', 0, 0);
                ctx.restore();

                for (const p of portions) {
                    const x = pkToX(p.pkMin, pkMin, pkMax, width, paddingLeft);
                    const w = Math.max(1, pkToX(p.pkMax, pkMin, pkMax, width, paddingLeft) - x);
                    const yTop = planStepToY(p.planStepMax, planMin, planMax, height, paddingTop);
                    const yBottom = planStepToY(p.planStepMin, planMin, planMax, height, paddingTop);
                    const h = Math.max(1, yBottom - yTop);
                    ctx.fillStyle = levelColor(p.compactionLevel, maxLevel);
                    ctx.strokeStyle = p.compactionLevel === 0 ? 'red' : 'black';
                    ctx.setLineDash([4, 2]);
                    ctx.fillRect(x, yTop, w, h);
                    ctx.strokeRect(x, yTop, w, h);
                    ctx.setLineDash([]);
                }

                ctx.fillStyle = '#666';
                ctx.font = '11px sans-serif';
                ctx.fillText(bottomLeftLabel, paddingLeft, paddingTop + height + 20);
                ctx.textAlign = 'right';
                ctx.fillText(bottomRightLabel, paddingLeft + width, paddingTop + height + 20);
                ctx.fillText(planMinLabel, paddingLeft - 8, paddingTop + height);
                ctx.fillText(planMaxLabel, paddingLeft - 8, paddingTop + 10);
                ctx.textAlign = 'left';
                ctx.font = '12px sans-serif';
            }

            const status = document.getElementById('portions-status');
            if (data.error) {
                status.className = 'portions-error';
                status.textContent = data.error;
            } else if (data.portionsCount !== undefined) {
                status.className = 'portions-info';
                let msg = data.portionsCount + ' portions';
                if (!data.portionsLimitAll && data.portionsAfterPlanStep !== undefined
                    && data.portionsAfterPlanStep > data.portionsCount) {
                    msg += ' (limited from ' + data.portionsAfterPlanStep + ', max ' + data.portionsLimit + ')';
                } else if (data.portionsTotal !== undefined && data.portionsTotal !== data.portionsCount
                    && (data.portionsLimitAll || data.portionsAfterPlanStep === data.portionsCount)) {
                    msg += ' (filtered from ' + data.portionsTotal + ')';
                }
                if (!data.planStepAll && data.planStepFrom !== undefined) {
                    msg += ', plan_step: '
                        + formatPlanStep(data.planStepFrom)
                        + ' .. '
                        + (data.planStepToInf ? 'inf' : formatPlanStep(data.planStepTo));
                } else if (data.planStepAll) {
                    msg += ', plan_step: all range';
                }
                if (data.compressed && data.pkLabels) {
                    msg += ' (compressed ordinal view, ' + data.pkLabels.length + ' boundaries, pk: '
                        + formatPkSchema() + ')';
                } else if (data.pk0ArrowType || (data.pkNames && data.pkNames.length)) {
                    msg += ' (native PK view, pk: ' + formatPkSchema() + ')';
                }
                status.textContent = msg;
            }

            const portions = data.portions || [];
            const pkLabels = data.pkLabels || [];
            const compressed = !!data.compressed;
            if (window.initPlanStepRangeInputs && data.planStepFrom !== undefined) {
                window.initPlanStepRangeInputs(data.planStepFrom, data.planStepTo, data.planStepToInf);
            }
            drawPortions(
                document.getElementById('portions-chart'),
                portions,
                data.maxCompactionLevel || 0,
                pkLabels,
                compressed
            );
            drawIntersections(
                document.getElementById('portions-intersections'),
                portions,
                pkLabels
            );
        })();
        </script>)";

    html << R"(
        <h3>Download Portions</h3>
        <p>Downloads the raw blob-storage bytes of the selected portions and the schema of each portion into one file.
        Leave Portion id end empty to download only Portion id start. At most 256 portions and 1 GiB of blob bytes.</p>
        <form class="portions-form" method="get" action="app">
            <input type="hidden" name="page" value="portions" />
            <input type="hidden" name="action" value="download" />
            <input type="hidden" name="TabletID" value=")"
         << TEscapeHtml(tabletId) << R"(" />
            <div class="portions-form-row">
                <label>Table pathId:</label>
                <select name="pathId">)";
    for (const auto& [pathId, _] : tables) {
        html << "<option value=\"" << pathId.GetRawValue() << "\"";
        if (pathId == selectedPathId) {
            html << " selected";
        }
        html << ">" << pathId.GetRawValue() << "</option>";
    }
    html << R"(</select>
            </div>
            <div class="portions-form-row">
                <label>Portion id start</label>
                <input type="number" name="portionIdStart" min="0" required="required" />
                <label>Portion id end</label>
                <input type="number" name="portionIdEnd" min="0" />
                <button type="submit">Download</button>
            </div>
        </form>)";

    return html.Str();
}

void TTxMonitoring::Complete(const TActorContext& ctx) {
    auto cgi = HttpInfoEvent->Get()->Cgi();
    auto path = HttpInfoEvent->Get()->PathInfo();
    TString htmlResult;

    if (cgi.Has("page") && cgi.Get("page") == "compaction") {
        htmlResult = RenderCompactionPage();
    } else if (cgi.Has("page") && cgi.Get("page") == "portions") {
        htmlResult = RenderPortionsPage();
    } else if (cgi.Has("page") && cgi.Get("page") == "cuthistory") {
        htmlResult = RenderCutHistoryPage();
    } else {
        htmlResult = RenderMainPage();
    }
    ctx.Send(HttpInfoEvent->Sender, new NMon::TEvRemoteHttpInfoRes(htmlResult));
}

bool TColumnShard::OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext& ctx) {
    if (!Executor() || !Executor()->GetStats().IsActive) {
        return false;
    }

    if (!ev) {
        return true;
    }

    auto cgi = ev->Get()->Cgi();
    if (cgi.Has("page") && cgi.Get("page") == "portions" && cgi.Get("action") == "download") {
        const auto* appData = AppData(ctx);
        if (appData->FeatureFlags.GetEnableTabletDevUiSecurePath() && !IsAdministrator(appData, ev->Get()->GetUserToken())) {
            ctx.Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes(NMonitoring::HTTPFORBIDDEN));
            return true;
        }
        return TryHandlePortionDownload(*this, ev, ctx);
    }

    if (cgi.Has("page") && cgi.Get("page") == "scan") {
        Send(ev->Forward(ScanDiagnosticsActorId));
        return true;
    }

    if (cgi.Has("page") && cgi.Get("page") == "scan_traces") {
        ctx.Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(RenderScanTracesPage(TabletID(), ctx.SelfID.NodeId())));
        return true;
    }

    if (cgi.Has("page") && cgi.Get("page") == "localdb_backup") {
        const auto* appData = AppData(ctx);
        if (appData->FeatureFlags.GetEnableTabletDevUiSecurePath() && !IsAdministrator(appData, ev->Get()->GetUserToken())) {
            ctx.Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes(NMonitoring::HTTPFORBIDDEN));
            return true;
        }
        return HandleLocalDbBackupPage(ev, ctx);
    }

    Execute(new TTxMonitoring(this, ev), ctx);
    return true;
}

}   // namespace NKikimr::NColumnShard
