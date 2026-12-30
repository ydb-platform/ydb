#include "kqp_table_parameters.h"

#include <ydb/core/kqp/opt/rbo/explain/kqp_explain_json.h>
#include <ydb/core/kqp/query_plan/table_label.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json.h>

#include <util/generic/algorithm.h>
#include <util/generic/cast.h>
#include <util/stream/str.h>

namespace NKikimr::NKqp {
namespace {

constexpr TStringBuf Placeholder = "null";

} // namespace

bool TTableParameters::TJsonPlan::Prepare(TString& json, const TTableBindings& bindings, TMap<TValue, ui32>& values) {
    if (json.empty()) {
        return true;
    }
    NJson::TJsonValue plan;
    if (!NJson::ReadJsonTree(json, &plan)) {
        return false;
    }

    // Record offsets while writing. Searching the text would also match literals and aliases.
    json.clear();
    TStringOutput out(json);
    NJsonWriter::TBuf writer(NJsonWriter::HEM_DONT_ESCAPE_HTML, &out);
    auto parameter = [&](const TString& path, EFormat format, const TString& database = {}) {
        writer.WriteNull();
        const auto it = values.emplace(TValue{path, format, database}, SafeIntegerCast<ui32>(values.size())).first;
        Positions.push_back({SafeIntegerCast<ui32>(json.size() - Placeholder.size()), it->second});
    };
    auto write = [&](auto& self, const NJson::TJsonValue& value, TStringBuf key) -> void {
        if (value.IsArray()) {
            writer.BeginList();
            for (const auto& item : value.GetArraySafe()) {
                self(self, item, key == "Tables" ? "Table" : "");
            }
            writer.EndList();
        } else if (value.IsMap()) {
            const auto& fields = value.GetMapSafe();
            if (key == "Table" && fields.contains("TableParameter")) {
                const auto& path = fields.at("TableParameter").GetStringSafe();
                if (const auto* db = fields.FindPtr("RelativeTo")) {
                    parameter(path, EFormat::Relative, db->GetStringSafe());
                } else {
                    parameter(path, EFormat::Basename);
                }
                return;
            }

            TVector<const NJson::TJsonValue::TMapType::value_type*> sorted;
            sorted.reserve(fields.size());
            for (const auto& field : fields) {
                sorted.push_back(&field);
            }
            SortBy(sorted, [](const auto* field) -> const TString& { return field->first; });

            writer.BeginObject();
            const auto* path = fields.FindPtr("Path");
            for (const auto* field : sorted) {
                const auto& [name, item] = *field;
                writer.WriteKey(name);
                if (name == "Table" && item.IsString() && path && path->IsString() && bindings.IsBound(path->GetStringSafe())) {
                    parameter(path->GetStringSafe(), EFormat::RboTable);
                } else {
                    self(self, item, name);
                }
            }
            writer.EndObject();
        } else if ((key == "Path" || key == "Table" || key == "name") && value.IsString() && bindings.IsBound(value.GetStringSafe())) {
            parameter(value.GetStringSafe(), EFormat::Path);
        } else {
            writer.WriteJsonValue(&value, /*sortKeys=*/true, PREC_NDIGITS, 17);
        }
    };
    write(write, plan, {});
    return true;
}

bool TTableParameters::TJsonPlan::Bind(TString& json, const TVector<TString>& values) const {
    if (Positions.empty()) {
        return true;
    }

    const TStringBuf source(json);
    TString result;
    size_t size = source.size();
    for (const auto& position : Positions) {
        size += values[position.Value].size();
    }
    result.reserve(size);
    size_t pos = 0;
    for (const auto& [offset, index] : Positions) {
        if (offset < pos || !source.SubStr(offset).StartsWith(Placeholder)) {
            return false;
        }
        result.append(source.data() + pos, offset - pos);
        result += values[index];
        pos = offset + Placeholder.size();
    }
    result.append(source.data() + pos, source.size() - pos);
    json = std::move(result);
    return true;
}

bool TTableParameters::BindPlans(NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings) const {
    // The query and its transactions can repeat the same paths and labels many times.
    TVector<TString> values;
    values.reserve(PlanValues.size());
    for (const auto& [name, format, database] : PlanValues) {
        auto path = bindings.Resolve(name);
        if (format == TJsonPlan::EFormat::RboTable) {
            NJson::TJsonValue read;
            SetRboReadTable(read, path);
            path = read["Table"].GetStringSafe();
        } else if (format != TJsonPlan::EFormat::Path) {
            path = FormatTableLabel(std::move(path), format == TJsonPlan::EFormat::Relative ? &database : nullptr);
        }
        TStringOutput out(values.emplace_back());
        NJsonWriter::TBuf(NJsonWriter::HEM_DONT_ESCAPE_HTML, &out).WriteString(path);
    }

    const int txCount = query.GetTransactions().size();
    int index = 0;
    for (const auto& plan : TxPlans) {
        if (plan.Copies > txCount - index) {
            return false;
        }
        auto& json = *query.MutableTransactions(index++)->MutablePlan();
        if (!plan.Bind(json, values)) {
            return false;
        }
        for (int copy = 1; copy < plan.Copies; ++copy) {
            query.MutableTransactions(index++)->SetPlan(json);
        }
    }
    return index == txCount && QueryPlan.Bind(*query.MutableQueryPlan(), values);
}

std::optional<TTableParameters> TTableParameters::TryCreate(NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings) {
    TTableParameters parameters;
    TMap<TJsonPlan::TValue, ui32> values;
    // New RBO attaches the same plan to every transaction. Prepare and bind each run once.
    const int txCount = query.GetTransactions().size();
    for (int i = 0; i < txCount;) {
        auto& plan = parameters.TxPlans.emplace_back();
        auto& json = *query.MutableTransactions(i)->MutablePlan();
        while (i + plan.Copies < txCount && query.GetTransactions(i + plan.Copies).GetPlan() == json) {
            ++plan.Copies;
        }
        if (!plan.Prepare(json, bindings, values)) {
            return std::nullopt;
        }
        for (int copy = 1; copy < plan.Copies; ++copy) {
            query.MutableTransactions(i + copy)->SetPlan(json);
        }
        i += plan.Copies;
    }
    if (!parameters.QueryPlan.Prepare(*query.MutableQueryPlan(), bindings, values)) {
        return std::nullopt;
    }
    parameters.PlanValues.resize(values.size());
    for (const auto& [value, index] : values) {
        parameters.PlanValues[index] = value;
    }

    TVector<TField> path;
    parameters.Collect(query, bindings, path);
    for (int i = 0; i < query.GetTableOps().size(); ++i) {
        if (const auto name = bindings.ParameterName(query.GetTableOps(i).GetTable()); !name.empty()) {
            parameters.TableOps.emplace_back(i, TString(name));
        }
    }
    for (int i = 0; i < query.GetTableInfos().size(); ++i) {
        if (const auto name = bindings.ParameterName(query.GetTableInfos(i).GetTableName()); !name.empty()) {
            parameters.TableInfos.emplace_back(i, TString(name));
        }
    }
    return parameters;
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
    size_t bytes = sizeof(*this) + QueryPlan.Positions.size() * sizeof(TJsonPlan::TPosition);
    for (const auto& plan : TxPlans) {
        bytes += sizeof(plan) + plan.Positions.size() * sizeof(TJsonPlan::TPosition);
    }
    for (const auto& value : PlanValues) {
        bytes += sizeof(value) + value.Path.size() + value.Database.size();
    }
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
