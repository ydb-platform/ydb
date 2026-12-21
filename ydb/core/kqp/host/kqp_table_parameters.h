#pragma once

#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/protos/kqp_physical.pb.h>

namespace NKikimr::NKqp {

// An immutable description of table operands in a physical query. Positions refer to fields
// in the proto, never to addresses in a particular execution's copy.
class TTableParameters {
public:
    using TArguments = NYql::TKikimrTablesData::TTableArguments;

    TTableParameters(const NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings);

    // Keep logical names in the template. The IDs used during optimization belong to the first
    // execution and must never be inherited by a subsequent request.
    bool PrepareTemplate(NKqpProto::TKqpPhyQuery& query, const TArguments& arguments) const;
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

    TVector<TOperand> Operands;
    TVector<std::pair<int, TString>> TableOps;
    TVector<std::pair<int, TString>> TableInfos;
    bool HasOpaqueSettings = false;
};

} // namespace NKikimr::NKqp
