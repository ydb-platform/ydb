#include "rbo_plan_comparison.h"

#include <ydb/core/kqp/opt/rbo/kqp_operator.h>
#include <ydb/core/kqp/opt/rbo/verification/semantic_snapshot.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json.h>
#include <util/string/builder.h>

namespace NKikimr::NKqp {
namespace {

TString ExactJson(const NJson::TJsonValue& value) {
    // TJsonValue::operator== uses FLT_EPSILON for doubles, which would hide
    // changes to scalar literals. Compare full-precision, key-sorted JSON.
    NJsonWriter::TBuf writer;
    writer.WriteJsonValue(&value, true, PREC_NDIGITS, 17);
    return writer.Str();
}

void SortUnorderedArray(NJson::TJsonValue& value) {
    if (!value.IsArray()) {
        return;
    }
    auto& entries = value.GetArraySafe();
    std::sort(entries.begin(), entries.end(), [](const auto& a, const auto& b) {
        return ExactJson(a) < ExactJson(b);
    });
}

TString CanonicalSnapshot(NJson::TJsonValue snapshot) {
    // Normalize only collections defined as unordered by snapshot v1. Never
    // sort arbitrary arrays: result positions, sort keys, expression arguments,
    // and UNION input/column correspondences carry meaning. Keep IU/node IDs;
    // this is structural comparison, not equivalence modulo ID renaming or
    // algebraic rewrites.
    if (snapshot.Has("schema")) {
        auto& tables = snapshot["schema"]["tables"];
        for (auto& table : tables.GetArraySafe()) {
            SortUnorderedArray(table["columns"]);
            SortUnorderedArray(table["unique_keys"]);
        }
        SortUnorderedArray(tables);
    }
    if (snapshot.Has("plan")) {
        auto& plan = snapshot["plan"];
        for (auto& node : plan["nodes"].GetArraySafe()) {
            const auto op = node["op"].GetStringSafe();
            if (op == "scan" || op == "point_lookup" ||
                (op == "project" && node.Has("ordered") && !node["ordered"].GetBooleanSafe())) {
                SortUnorderedArray(node["columns"]);
            }
            if (node.Has("predicate_columns")) {
                SortUnorderedArray(node["predicate_columns"]);
            }
            if (op == "join" || op == "aggregate") {
                SortUnorderedArray(node["keys"]);
            }
            if (op == "aggregate") {
                SortUnorderedArray(node["aggregates"]);
            }
        }
        SortUnorderedArray(plan["nodes"]);
        if (plan.Has("subplans")) {
            SortUnorderedArray(plan["subplans"]);
        }
    }
    return ExactJson(snapshot);
}

bool HasSnapshot(const NJson::TJsonValue& entry) {
    return !entry.Has("unsupported") && entry["snapshot"].IsMap() && !entry["snapshot"].GetMapSafe().empty();
}

} // namespace

void TTranslatedPlanCapture::OnPlanConverted(const TVector<TIntrusivePtr<TOpRoot>>& roots, TRBOContext& ctx) noexcept {
    NJson::TJsonValue bundle(NJson::JSON_ARRAY);
    for (const auto& root : roots) {
        NJson::TJsonValue entry(NJson::JSON_MAP);
        try {
            const auto& props = root->PlanProps;
            auto& identity = entry["identity"];
            identity["physical_tx_group"] = props.PhysicalTxGroup;
            identity["effect_priority"] = props.EffectPriority;
            identity["result_index"] = props.ResultIndex
                ? NJson::TJsonValue(ui64(*props.ResultIndex)) : NJson::TJsonValue(NJson::JSON_NULL);
            identity["unordered_result"] = props.UnorderedResult;
            auto snapshot = CaptureInitialSemanticSnapshotV1(*root, ctx);
            if (!snapshot.IsSupported()) {
                entry["unsupported"] = snapshot.UnsupportedReason;
            } else if (snapshot.Json.empty()) {
                entry["unsupported"] = "Exporter returned an empty snapshot";
            } else {
                NJson::ReadJsonTree(snapshot.Json, &entry["snapshot"], true);
            }
        } catch (const std::exception& e) {
            entry["unsupported"] = TStringBuilder() << "Snapshot capture failed: " << e.what();
        } catch (...) {
            entry["unsupported"] = "Snapshot capture failed with an unknown exception";
        }
        bundle.AppendValue(std::move(entry));
    }
    std::lock_guard guard(Mutex);
    Bundles.AppendValue(std::move(bundle));
}

NJson::TJsonValue TTranslatedPlanCapture::GetBundles() const {
    std::lock_guard guard(Mutex);
    return Bundles;
}

TPlanComparison CompareTranslatedPlans(const NJson::TJsonValue& legacy, const NJson::TJsonValue& candidate) {
    TPlanComparison result;
    const auto& left = legacy.GetArraySafe();
    const auto& right = candidate.GetArraySafe();
    if (left.size() != right.size()) {
        result.Mismatch = "Different numbers of PlanConverter invocations";
        return result;
    }
    if (left.empty()) {
        result.Gaps.AppendValue("Neither pipeline reached PlanConverter (frontend/optimizer fallback)");
    }
    for (size_t b = 0; b < left.size(); ++b) {
        const auto& lroots = left[b].GetArraySafe();
        const auto& rroots = right[b].GetArraySafe();
        if (lroots.size() != rroots.size()) {
            result.Mismatch = TStringBuilder() << "Bundle " << b << ": different root counts";
            return result;
        }
        if (lroots.empty()) {
            result.Gaps.AppendValue(TStringBuilder() << "Bundle " << b << ": no roots");
        }
        for (size_t r = 0; r < lroots.size(); ++r) {
            const auto& l = lroots[r];
            const auto& c = rroots[r];
            const TString location = TStringBuilder() << "Bundle " << b << ", root " << r;
            if (ExactJson(l["identity"]) != ExactJson(c["identity"])) {
                result.Mismatch = location + ": different root/result identity";
                return result;
            }
            if (!HasSnapshot(l) || !HasSnapshot(c)) {
                NJson::TJsonValue gap(NJson::JSON_MAP);
                gap["location"] = location;
                gap["legacy"] = l.Has("unsupported") ? l["unsupported"] : NJson::TJsonValue(HasSnapshot(l) ? "supported" : "missing or empty snapshot");
                gap["candidate"] = c.Has("unsupported") ? c["unsupported"] : NJson::TJsonValue(HasSnapshot(c) ? "supported" : "missing or empty snapshot");
                result.Gaps.AppendValue(std::move(gap));
                continue;
            }
            if (CanonicalSnapshot(l["snapshot"]) != CanonicalSnapshot(c["snapshot"])) {
                result.Mismatch = location + ": different semantic snapshots";
                return result;
            }
            ++result.ComparedRoots;
        }
    }
    return result;
}

} // namespace NKikimr::NKqp
