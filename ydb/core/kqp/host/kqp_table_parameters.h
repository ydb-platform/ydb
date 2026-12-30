#pragma once

#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/protos/kqp_physical.pb.h>

#include <optional>
#include <tuple>

namespace NKikimr::NKqp {

// Record field paths once during compilation so they work on any copy of the plan.
class TTableParameters {
public:
    using TArguments = NYql::TKikimrTablesData::TTableArguments;

    // Replace dynamic JSON fields with placeholders before copying the plan into the cache.
    static std::optional<TTableParameters> TryCreate(NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings);

    // Strip the first execution's table IDs and versions before caching.
    bool PrepareTemplate(NKqpProto::TKqpPhyQuery& query, const TArguments& arguments) const;
    // Bind the compiled query on a miss or a private copy of the template on a hit.
    bool Bind(NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings, const TArguments& arguments) const;
    size_t ByteSize() const;

private:
    TTableParameters() = default;

    struct TField {
        const google::protobuf::FieldDescriptor* Descriptor;
        int Index;
    };

    struct TOperand {
        TString Name;
        TVector<TField> Path;

        NKqpProto::TKqpPhyTableId& Get(NKqpProto::TKqpPhyQuery& query) const;
    };

    struct TJsonPlan {
        enum class EFormat { Path, RboTable, Relative, Basename };
        struct TValue {
            TString Path;
            EFormat Format;
            TString Database;

            bool operator<(const TValue& other) const {
                return std::tie(Path, Format, Database) < std::tie(other.Path, other.Format, other.Database);
            }
        };

        struct TPosition {
            ui32 Offset;
            ui32 Value;
        };
        TVector<TPosition> Positions;
        int Copies = 1;

        bool Prepare(TString& json, const TTableBindings& bindings, TMap<TValue, ui32>& values);
        bool Bind(TString& json, const TVector<TString>& values) const;
    };

    void Collect(const google::protobuf::Message& message, const TTableBindings& bindings, TVector<TField>& path);
    bool BindPlans(NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings) const;

    TVector<TJsonPlan::TValue> PlanValues;
    TVector<TJsonPlan> TxPlans;
    TJsonPlan QueryPlan;
    TVector<TOperand> Operands;
    TVector<std::pair<int, TString>> TableOps;
    TVector<std::pair<int, TString>> TableInfos;
    bool HasOpaqueSettings = false;
};

} // namespace NKikimr::NKqp
