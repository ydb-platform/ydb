#include "tpc_base.h"

#include <ydb/library/workload/benchmark_base/workload.h_serialized.h>
#include <ydb/public/lib/scheme_types/scheme_type_id.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/library/workload/abstract/colors.h>

#include <library/cpp/resource/resource.h>
#include <library/cpp/streams/factory/open_by_signature/factory.h>
#include <library/cpp/colorizer/colors.h>
#include <util/stream/file.h>
#include <util/string/split.h>
#include <util/string/strip.h>

namespace NYdbWorkload {

TTpcBaseWorkloadGenerator::TTpcBaseWorkloadGenerator(const TTpcBaseWorkloadParams& params)
    : TWorkloadGeneratorBase(params)
    , FloatMode(params.GetFloatMode())
    , Params(params)
{}

TTpcBaseWorkloadParams::EFloatMode TTpcBaseWorkloadGenerator::DetectFloatMode() const {
    if (!Params.TableClient) { //dry run case
        return TTpcBaseWorkloadParams::EFloatMode::DOUBLE;
    }
    const auto [table, column] = GetTableAndColumnForDetectFloatMode();
    auto session = Params.TableClient->GetSession(NYdb::NTable::TCreateSessionSettings()).ExtractValueSync();
    if (!session.IsSuccess()) {
        ythrow yexception() << "Cannot create session: " << session.GetIssues().ToString() << Endl;
    }
    const auto path = Params.GetFullTableName(table.c_str());
    const auto tableDescr = session.GetSession().DescribeTable(path).ExtractValueSync();
    if (!tableDescr.IsSuccess()) {
        ythrow yexception() << "Cannot describe table " << path << ": " << tableDescr.GetIssues().ToString();
    }

    const auto floatMode = [&column](const NYdb::TType& columnType) {
        NYdb::TTypeParser type(columnType);
        if (type.GetKind() == NYdb::TTypeParser::ETypeKind::Optional) {
            type.OpenOptional();
        }
        if (type.GetKind() == NYdb::TTypeParser::ETypeKind::Decimal) {
            return TTpcBaseWorkloadParams::EFloatMode::DECIMAL;
        }
        if (type.GetKind() == NYdb::TTypeParser::ETypeKind::Primitive &&
            (type.GetPrimitive() == NYdb::EPrimitiveType::Double || type.GetPrimitive() == NYdb::EPrimitiveType::Float)) {
            return TTpcBaseWorkloadParams::EFloatMode::DOUBLE;
        }
        ythrow yexception() << "Invalid column " << column << " type: " << columnType.ToString();
    };

    // DescribeTable returns the scheme entry but no columns for external tables.
    if (tableDescr.GetEntry().Type == NYdb::NScheme::ESchemeEntryType::ExternalTable) {
        const auto result = session.GetSession().DescribeExternalTable(path).ExtractValueSync();
        if (!result.IsSuccess()) {
            ythrow yexception() << "Cannot describe external table " << path << ": " << result.GetIssues().ToString();
        }
        const auto description = result.GetExternalTableDescription();
        for (const auto& col : NYdb::TProtoAccessor::GetProto(description).columns()) {
            if (col.name() == column) {
                return floatMode(NYdb::TType(col.type()));
            }
        }
    } else {
        for (const auto& col : tableDescr.GetTableDescription().GetTableColumns()) {
            if (col.Name == column) {
                return floatMode(col.Type);
            }
        }
    }
    ythrow yexception() << "There is no column " << column << " in table " << table;
}

TQueryInfoList TTpcBaseWorkloadGenerator::GetInitialData() {
    return {};
}

TVector<IWorkloadQueryGenerator::TWorkloadType> TTpcBaseWorkloadGenerator::GetSupportedWorkloadTypes() const {
    return {TWorkloadType(0, "bench", "Perform benchmark", TWorkloadType::EKind::Benchmark)};
}

TString TTpcBaseWorkloadGenerator::GetExpectedResult(const TString& name, const TString& resourcePrefix) const {
    const auto key = resourcePrefix + "s" + ToString(Params.GetScale()) + "_canonical/q" + name + ".result";
    if (NResource::Has(key)) {
        return NResource::Find(key);
    }
    if (NResource::Has(key + ".gz")) {
        const auto data = NResource::Find(key + ".gz");
        auto input = OpenOwnedMaybeCompressedInput(MakeHolder<TStringInput>(data));
        return input->ReadAll();
    }
    return {};
}

TQueryInfoList TTpcBaseWorkloadGenerator::GetWorkload(int type) {
    TQueryInfoList result;
    if (type) {
        return result;
    }
    FloatMode = DetectFloatMode();
    auto resourcePrefix = "resfs/file/" + Params.GetWorkloadName() + "/";
    SubstGlobal(resourcePrefix, "-", "");
    resourcePrefix.to_lower();
    TVector<TString> queries;
    NResource::TResources qresources;
    const auto prefix = resourcePrefix + "queries/yql/q";
    NResource::FindMatch(prefix, &qresources);
    for (const auto& r: qresources) {
        ui32 num;
        TStringBuf q(r.Key);
        if (!q.SkipPrefix(prefix) || !q.ChopSuffix(".sql") || !TryFromString(q, num)) {
            continue;
        }
        if (queries.size() < num + 1) {
            queries.resize(num + 1);
        }
        queries[num] = r.Data;
    }
    for (auto& query : queries) {
        PatchQuery(query, &query - queries.cbegin());
        result.emplace_back();
        result.back().Query = query;
        if (Params.GetCheckCanonical()) {
            for (const auto& name: {ToString(&query - queries.data()), ToString(&query - queries.data()) + "." + ToString(FloatMode)}) {
                result.back().ExpectedResult = GetExpectedResult(name, resourcePrefix);
                if (!result.back().ExpectedResult.empty()) {
                    break;
                }
            }
        }
    }
    return result;
}

void TTpcBaseWorkloadGenerator::PatchQuery(TString& query, size_t index) const {
    query = (TStringBuilder() << "--# " << Params.GetWorkloadName() << " Scale " << Params.GetScale() << " Query " << index << Endl << Endl) + query;
    SubstGlobal(query, "{% include 'header.sql.jinja' %}", GetHeader(query));
    SubstGlobal(query, "{path}", Params.GetFullTableName(nullptr) + "/");
    const auto tableJson = GetTablesJson();
    for (const auto& table: tableJson["tables"].GetArray()) {
        const auto& tableName = table["name"].GetString();
        const auto tableFullName = (Params.GetPath() ? Params.GetPath() + "/" : "") + tableName;
        SubstGlobal(query, 
            TStringBuilder() << "{{" << tableName << "}}", 
            TStringBuilder() << Params.GetTablePathQuote() << tableFullName << Params.GetTablePathQuote()
        );
    }
}

void TTpcBaseWorkloadGenerator::FilterHeader(IOutputStream& result, TStringBuf header, const TString& query) const {
    TStringBuilder scaleFactor;
    scaleFactor << "$scale_factor = ";
    switch(FloatMode) {
    case TTpcBaseWorkloadParams::EFloatMode::DOUBLE:
        scaleFactor << Params.GetScale();
        break;
    case TTpcBaseWorkloadParams::EFloatMode::DECIMAL:
        scaleFactor << "cast('" << Params.GetScale() << "' as decimal(35,2))";
        break;
    }
    scaleFactor << ";";
    for(TStringBuf line; header.ReadLine(line);) {
        const auto pos = line.find('=');
        if (pos == line.npos) {
            continue;
        }
        const auto name = StripString(line.SubString(0, pos));
        if (name == "$scale_factor") {
            line = scaleFactor; 
        } 
        for(auto posInQ = query.find(name); posInQ != query.npos; posInQ = query.find(name, posInQ)) {
            posInQ += name.length();
            if (posInQ >= query.length() || !IsAsciiAlnum(query[posInQ]) && query[posInQ] != '_') {
                result << line << Endl;
                break;
            }
        }
    }
}

TString TTpcBaseWorkloadGenerator::GetHeader(const TString& query) const {
    TStringBuilder header;
    switch (FloatMode) {
    case TTpcBaseWorkloadParams::EFloatMode::DOUBLE:
        FilterHeader(header.Out, NResource::Find("consts.yql"), query);
        break;
    case TTpcBaseWorkloadParams::EFloatMode::DECIMAL:
        FilterHeader(header.Out, NResource::Find("consts_decimal.yql"), query);
        break;
    }
    return header;
}

void TTpcBaseWorkloadParams::ConfigureOpts(NLastGetopt::TOpts& opts, const ECommandType commandType, int workloadType) {
    TWorkloadBaseParams::ConfigureOpts(opts, commandType, workloadType);
    TStringBuilder floatDescr;
    auto colors = GetColors(Cout);
    floatDescr << "Float mode. Defines the type to be used for floating-point values. Available options:" << Endl
        << "  " << colors.BoldColor() << EFloatMode::DOUBLE << colors.OldColor() << Endl
        << "    Use native Float type for floating-point values." << Endl
        << "  " << colors.BoldColor() << EFloatMode::DECIMAL << colors.OldColor() << Endl
        << "    Use Decimal type with canonical precision and scale." << Endl;
    switch (commandType) {
    case TWorkloadParams::ECommandType::Run:
        opts.AddLongOption("syntax", "Query syntax [yql]")
            .Hidden()
            .Handler1T<TString>("yql", [this](const TString& arg) {
                if (arg == "yql") {
                    Syntax = EQuerySyntax::YQL;
                } else {
                    throw yexception() << "Unknown syntax option \"" << arg << "\"";
                }
            });
        opts.AddLongOption("scale", "Sets the percentage of the benchmark's data size and workload to use, relative to full scale.")
            .DefaultValue(Scale).StoreResult(&Scale);
        break;
    case TWorkloadParams::ECommandType::Init:
        opts.AddLongOption("float-mode", floatDescr)
            .StoreResult(&FloatMode).DefaultValue(FloatMode);
        opts.AddLongOption("scale", "Sets the percentage of the benchmark's data size and workload to use, relative to full scale.")
            .DefaultValue(Scale).StoreResult(&Scale);
        break;
    default:
        break;
    }
}


}
