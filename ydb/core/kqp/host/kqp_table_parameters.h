#pragma once

#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/protos/kqp_physical.pb.h>

namespace NKikimr::NKqp {

// Record field paths once during compilation so they work on any copy of the plan.
class TTableParameters {
public:
    using TArguments = NYql::TKikimrTablesData::TTableArguments;

    TTableParameters(const NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings, TString database);

    // Strip the first execution's table IDs and versions before caching.
    bool PrepareTemplate(NKqpProto::TKqpPhyQuery& query, const TArguments& arguments) const;
    // Bind the compiled query on a miss or a private copy of the template on a hit.
    bool Bind(NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings, const TArguments& arguments) const;
    size_t ByteSize() const;

private:
    struct TField {
        const google::protobuf::FieldDescriptor* Descriptor;
        int Index;
    };

    struct TOperand {
        TString Name;
        TVector<TField> Path;

        NKqpProto::TKqpPhyTableId& Get(NKqpProto::TKqpPhyQuery& query) const;
    };

    void Collect(const google::protobuf::Message& message, const TTableBindings& bindings, TVector<TField>& path);

    TString Database;
    TVector<TOperand> Operands;
    TVector<std::pair<int, TString>> TableOps;
    TVector<std::pair<int, TString>> TableInfos;
    bool HasOpaqueSettings = false;
};

} // namespace NKikimr::NKqp
