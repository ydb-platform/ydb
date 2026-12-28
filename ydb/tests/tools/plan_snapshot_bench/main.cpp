#include "frontend.h"

#include <ydb/public/api/protos/ydb_query.pb.h>

#include <util/generic/vector.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/stream/output.h>
#include <util/string/cast.h>

#include <algorithm>
#include <array>

namespace NKikimr::NKqp::NBench {
namespace {

using TRequest = Ydb::Query::ExecuteQueryRequest;
constexpr int SnapshotField = 5;

const TString& Payload(const TRequest& request, bool snapshot) {
    const auto& fields = request.GetReflection()->GetUnknownFields(request);
    if (snapshot) {
        Y_ENSURE(!request.has_query_content() && fields.field_count() == 1);
        const auto& field = fields.field(0);
        Y_ENSURE(field.number() == SnapshotField && field.type() == google::protobuf::UnknownField::TYPE_LENGTH_DELIMITED);
        return field.length_delimited();
    }
    Y_ENSURE(!fields.field_count() && request.query_content().syntax() == Ydb::Query::SYNTAX_YQL_V1);
    return request.query_content().text();
}

void Benchmark(const TString& dir, const TString& name, size_t samples) {
    const std::array<TString, 2> paths = {name + ".yql", name + ".snapshot"};
    std::array<TString, 2> wires;
    std::array<TVector<ui64>, 2> totals;
    TString expected;
    for (bool snapshot : {false, true}) {
        auto& wire = wires[snapshot];
        wire = TFileInput(dir + "/" + paths[snapshot] + ".pb").ReadAll();
        TRequest request;
        Y_ENSURE(request.ParseFromString(wire) && request.exec_mode() == Ydb::Query::EXEC_MODE_EXECUTE);
        const bool bound = name == "parameterized" || name == "tpcc_warehouse_tax";
        Y_ENSURE(request.parameters_size() == int(bound));
        if (bound) {
            const auto& binding = request.parameters().at("$param_1");
            Y_ENSURE(binding.type().optional_type().item().type_id() == Ydb::Type::INT32 && binding.value().has_int32_value()
                && binding.value().int32_value() == (name == "parameterized" ? 2 : 1));
        }
        auto result = Run(name, Payload(request, snapshot), snapshot, true);
        Y_ENSURE(!result.Signature.empty());
        if (!snapshot) {
            expected = std::move(result.Signature);
        } else {
            Y_ENSURE(expected == result.Signature, name << " mismatch\nYQL: " << expected << "\nFDW: " << result.Signature);
        }
        totals[snapshot].reserve(samples);
    }

    constexpr size_t Warmup = 10;
    for (size_t i = 0; i < Warmup + samples; ++i) {
        for (size_t j = 0; j < 2; ++j) {
            const bool snapshot = (i + j) % 2;
            const auto start = NowNs();
            TRequest request;
            Y_ENSURE(request.ParseFromString(wires[snapshot]));
            auto result = Run(name, Payload(request, snapshot), snapshot, false);
            if (i >= Warmup) {
                totals[snapshot].push_back(result.FinishedNs - start);
            }
        }
    }
    for (bool snapshot : {false, true}) {
        auto& times = totals[snapshot];
        std::sort(times.begin(), times.end());
        Cout << paths[snapshot] << '\t' << wires[snapshot].size() << '\t' << times[samples / 2]
             << '\t' << times[samples * 95 / 100] << Endl;
    }
}

} // namespace
} // namespace NKikimr::NKqp::NBench

int main(int argc, char** argv) {
    using namespace NKikimr::NKqp::NBench;
    try {
        Y_ENSURE(argc == 3 || argc == 4, "usage: ydb-plan-snapshot-bench INPUT_DIR SAMPLES [CASE]");
        Y_ENSURE(!TRequest::descriptor()->FindFieldByNumber(SnapshotField), "Query field 5 is no longer available");
        const auto samples = FromString<size_t>(argv[2]);
        Y_ENSURE(samples >= 1 && samples <= 1000000);
        Cout << "case\tbytes\ttotal_p50_ns\ttotal_p95_ns" << Endl;
        bool found = false;
        for (const TString name : {"simple", "parameterized", "tpcc_warehouse_tax", "join4", "join_long"}) {
            if (argc == 3 || name == argv[3]) {
                Benchmark(argv[1], name, samples);
                found = true;
            }
        }
        Y_ENSURE(found, "Unknown fixture");
        return 0;
    } catch (const std::exception& e) {
        Cerr << e.what() << Endl;
        return 1;
    }
}
