#include <yt/yql/providers/yt/codec/yt_codec.h>
#include <yt/yql/providers/yt/lib/skiff/yql_skiff_schema.h>

#include <yt/cpp/mapreduce/interface/format.h>

#include <yql/essentials/utils/yql_panic.h>

#include <util/string/builder.h>

namespace NYql {

    NYT::TFormat TMkqlIOSpecs::MakeOutputFormat() const {
        if (UseBlockOutput_) {
            return NYT::TFormat(NYT::TNode("arrow"));
        }

        if (!UseSkiff_ || Outputs.empty()) {
            return NYT::TFormat::YsonBinary();
        }

        YQL_ENSURE(!OutputSpec.IsUndefined());
        NYT::TNode formatConfig = TablesSpecToOutputSkiff(OutputSpec);
        return NYT::TFormat(formatConfig);
    }

    NYT::TFormat TMkqlIOSpecs::MakeOutputFormat(size_t tableIndex) const {
        Y_ENSURE(tableIndex < Outputs.size(), "Invalid output table index: " << tableIndex);

        if (UseBlockOutput_) {
            YQL_ENSURE(tableIndex == 0);
            return NYT::TFormat(NYT::TNode("arrow"));
        }

        if (!UseSkiff_) {
            return NYT::TFormat::YsonBinary();
        }

        YQL_ENSURE(!OutputSpec.IsUndefined());
        NYT::TNode formatConfig = SingleTableSpecToOutputSkiff(OutputSpec, tableIndex);
        return NYT::TFormat(formatConfig);
    }

    NYT::TFormat TMkqlIOSpecs::MakeInputFormat(const THashSet<TString>& auxColumns) const {
        if (UseBlockInput_) {
            YQL_ENSURE(auxColumns.empty());
            return NYT::TFormat(NYT::TNode("arrow"));
        }

        if (!UseSkiff_ || Inputs.empty()) {
            return NYT::TFormat::YsonBinary();
        }

        NYT::TNode formatConfig = NYT::TNode("skiff");
        auto& skiffConfig = formatConfig.Attributes();
        auto schemas = NYT::TNode::CreateList();
        THashMap<const TDecoderSpec*, size_t> uniqDecoders;
        for (size_t i = 0; i < Inputs.size(); ++i) {
            auto input = Inputs[i];
            size_t schemaId = uniqDecoders.size();
            auto p = uniqDecoders.emplace(input, schemaId);
            if (p.second) {
                THashMap<TString, ui32> structColumns;
                for (size_t f = 0; f < input->StructSize; ++f) {
                    structColumns[input->FieldsVec[f].Name] = f;
                }

                NYT::TNode tableSchema = SingleTableSpecToInputSkiffSchema(InputSpec, i, structColumns, auxColumns,
                                                                           SystemFields_.HasFlags(ESystemField::RowIndex),
                                                                           SystemFields_.HasFlags(ESystemField::RangeIndex),
                                                                           SystemFields_.HasFlags(ESystemField::KeySwitch));
                skiffConfig["skiff_schema_registry"][TStringBuilder() << "table" << schemaId] = tableSchema;
            } else {
                schemaId = p.first->second;
            }

            schemas.Add(NYT::TNode(TStringBuilder() << "$table" << schemaId));
        }

        skiffConfig["table_skiff_schemas"] = schemas;
        return NYT::TFormat(formatConfig);
    }

    NYT::TFormat TMkqlIOSpecs::MakeInputFormat(size_t tableIndex) const {
        Y_ENSURE(tableIndex < Inputs.size(), "Invalid output table index: " << tableIndex);

        if (UseBlockInput_) {
            YQL_ENSURE(tableIndex == 0);
            return NYT::TFormat(NYT::TNode("arrow"));
        }

        if (!UseSkiff_) {
            return NYT::TFormat::YsonBinary();
        }

        NYT::TNode formatConfig = NYT::TNode("skiff");

        auto input = Inputs[tableIndex];
        THashMap<TString, ui32> structColumns;
        for (size_t f = 0; f < input->StructSize; ++f) {
            structColumns[input->FieldsVec[f].Name] = f;
        }

        NYT::TNode tableSchema = SingleTableSpecToInputSkiffSchema(InputSpec, tableIndex, structColumns, {},
                                                                   SystemFields_.HasFlags(ESystemField::RowIndex),
                                                                   SystemFields_.HasFlags(ESystemField::RangeIndex),
                                                                   SystemFields_.HasFlags(ESystemField::KeySwitch));

        auto& skiffConfig = formatConfig.Attributes();
        skiffConfig["table_skiff_schemas"] = NYT::TNode::CreateList().Add(std::move(tableSchema));

        return NYT::TFormat(formatConfig);
    }

} // namespace NYql
