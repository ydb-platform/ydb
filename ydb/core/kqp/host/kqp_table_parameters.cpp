#include "kqp_table_parameters.h"

#include <ydb/core/kqp/opt/rbo/explain/kqp_explain_json.h>
#include <ydb/core/kqp/query_plan/table_label.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json.h>

namespace NKikimr::NKqp {
namespace {

// Only rewrite table properties. The same text can be a string literal, a column or an alias.
void BindPlanTables(NJson::TJsonValue& value, const TTableBindings& bindings) {
    if (value.IsArray()) {
        for (auto& item : value.GetArraySafe()) {
            BindPlanTables(item, bindings);
        }
    } else if (value.IsMap()) {
        const auto resolve = [&](const TString& path) { return bindings.Resolve(path); };
        auto& fields = value.GetMapSafe();
        auto* path = fields.FindPtr("Path");
        auto* table = fields.FindPtr("Table");
        if (path && path->IsString() && table && table->IsString() && bindings.IsBound(path->GetStringSafe())) {
            SetRboReadTable(value, bindings.Resolve(path->GetStringSafe()));
        }
        for (auto& [key, item] : fields) {
            if ((key == "Path" || key == "Table" || key == "name") && item.IsString()) {
                const auto& text = item.GetStringSafe();
                if (bindings.IsBound(text)) {
                    item = bindings.Resolve(text);
                }
            } else if (key == "Table" && item.IsMap()) {
                BindTableLabel(item, resolve);
            } else if (key == "Tables" && item.IsArray()) {
                for (auto& name : item.GetArraySafe()) {
                    if (name.IsString()) {
                        name = bindings.Resolve(name.GetStringSafe());
                    } else if (!BindTableLabel(name, resolve)) {
                        BindPlanTables(name, bindings);
                    }
                }
            } else {
                BindPlanTables(item, bindings);
            }
        }
    }
}

bool BindPlans(NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings) {
    // New RBO attaches the same plan to every transaction. Rewrite consecutive copies once.
    TString previous;
    TString rewritten;
    auto rewrite = [&](TString& json) {
        if (json == previous) {
            json = rewritten;
            return true;
        }
        NJson::TJsonValue plan;
        if (!NJson::ReadJsonTree(json, &plan)) {
            return false;
        }
        BindPlanTables(plan, bindings);
        NJsonWriter::TBuf writer;
        writer.WriteJsonValue(&plan, /*sortKeys=*/true, PREC_NDIGITS, 17);
        previous = std::move(json);
        rewritten = writer.Str();
        json = rewritten;
        return true;
    };
    for (auto& tx : *query.MutableTransactions()) {
        if (!tx.GetPlan().empty() && !rewrite(*tx.MutablePlan())) {
            return false;
        }
    }
    return query.GetQueryPlan().empty() || rewrite(*query.MutableQueryPlan());
}

} // namespace

TTableParameters::TTableParameters(const NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings) {
    TVector<TField> path;
    Collect(query, bindings, path);
    for (int i = 0; i < query.GetTableOps().size(); ++i) {
        if (const auto name = bindings.ParameterName(query.GetTableOps(i).GetTable()); !name.empty()) {
            TableOps.emplace_back(i, TString(name));
        }
    }
    for (int i = 0; i < query.GetTableInfos().size(); ++i) {
        if (const auto name = bindings.ParameterName(query.GetTableInfos(i).GetTableName()); !name.empty()) {
            TableInfos.emplace_back(i, TString(name));
        }
    }
}

// Discover references only once, while compiling. All native sources, sinks and indexes use
// TKqpPhyTableId. Provider-specific settings cannot safely be reused across tables.
void TTableParameters::Collect(const google::protobuf::Message& message, const TTableBindings& bindings, TVector<TField>& path) {
    if (message.GetDescriptor() == NKqpProto::TKqpPhyTableId::descriptor()) {
        const auto& id = static_cast<const NKqpProto::TKqpPhyTableId&>(message);
        if (const auto name = bindings.ParameterName(id.GetPath()); !name.empty()) {
            Operands.push_back({TString(name), path});
        }
        return;
    }
    if (message.GetDescriptor() == google::protobuf::Any::descriptor()) {
        HasOpaqueSettings = true;
        return;
    }
    const auto* reflection = message.GetReflection();
    std::vector<const google::protobuf::FieldDescriptor*> fields;
    reflection->ListFields(message, &fields);
    for (const auto* field : fields) {
        if (field->cpp_type() != google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
            continue;
        }
        const int count = field->is_repeated() ? reflection->FieldSize(message, field) : 1;
        for (int i = 0; i < count; ++i) {
            path.push_back({field, i});
            Collect(field->is_repeated() ? reflection->GetRepeatedMessage(message, field, i)
                                        : reflection->GetMessage(message, field), bindings, path);
            path.pop_back();
        }
    }
}

NKqpProto::TKqpPhyTableId& TTableParameters::TOperand::Get(NKqpProto::TKqpPhyQuery& query) const {
    google::protobuf::Message* message = &query;
    for (const auto& [field, index] : Path) {
        const auto* reflection = message->GetReflection();
        message = field->is_repeated() ? reflection->MutableRepeatedMessage(message, field, index)
                                       : reflection->MutableMessage(message, field);
    }
    return static_cast<NKqpProto::TKqpPhyTableId&>(*message);
}

bool TTableParameters::PrepareTemplate(NKqpProto::TKqpPhyQuery& query, const TArguments& arguments) const {
    if (HasOpaqueSettings || Operands.empty()) {
        return false;
    }
    for (const auto& operand : Operands) {
        auto& id = operand.Get(query);
        const auto* arg = arguments.FindPtr(operand.Name);
        if (!arg || id.GetOwnerId() != (*arg)->PathId.OwnerId() || id.GetTableId() != (*arg)->PathId.TableId()
            || id.GetVersion() != (*arg)->SchemaVersion) {
            return false;
        }
        id.Clear();
        id.SetPath(operand.Name);
    }
    for (const auto& [index, name] : TableOps) {
        query.MutableTableOps(index)->SetTable(name);
    }
    for (const auto& [index, name] : TableInfos) {
        auto& info = *query.MutableTableInfos(index);
        info.SetTableName(name);
        info.ClearTableId();
        info.ClearSchemaVersion();
    }
    return true;
}

bool TTableParameters::Bind(NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings, const TArguments& arguments) const {
    for (const auto& operand : Operands) {
        const auto* arg = arguments.FindPtr(operand.Name);
        if (!arg) {
            return false;
        }
        auto& id = operand.Get(query);
        id.SetPath((*arg)->Name);
        id.SetOwnerId((*arg)->PathId.OwnerId());
        id.SetTableId((*arg)->PathId.TableId());
        id.SetVersion((*arg)->SchemaVersion);
    }
    for (const auto& [index, name] : TableOps) {
        const auto* arg = arguments.FindPtr(name);
        if (!arg) {
            return false;
        }
        query.MutableTableOps(index)->SetTable((*arg)->Name);
    }
    for (const auto& [index, name] : TableInfos) {
        const auto* arg = arguments.FindPtr(name);
        if (!arg) {
            return false;
        }
        auto& info = *query.MutableTableInfos(index);
        info.SetTableName((*arg)->Name);
        info.MutableTableId()->SetOwnerId((*arg)->PathId.OwnerId());
        info.MutableTableId()->SetTableId((*arg)->PathId.TableId());
        info.SetSchemaVersion((*arg)->SchemaVersion);
    }
    return BindPlans(query, bindings);
}

size_t TTableParameters::ByteSize() const {
    size_t bytes = sizeof(*this);
    for (const auto& operand : Operands) {
        bytes += sizeof(operand) + operand.Name.size() + operand.Path.size() * sizeof(TField);
    }
    for (const auto* entries : {&TableOps, &TableInfos}) {
        for (const auto& entry : *entries) {
            bytes += sizeof(entry) + entry.second.size();
        }
    }
    return bytes;
}

} // namespace NKikimr::NKqp
