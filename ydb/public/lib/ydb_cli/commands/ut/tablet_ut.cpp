#include <ydb/public/lib/ydb_cli/commands/ydb_admin.h>
#include <ydb/public/api/grpc/draft/ydb_tablet_v1.grpc.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <util/generic/scope.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/system/tempfile.h>

#include <limits>

namespace NYdb::NConsoleClient {
namespace {

class TTabletService : public Ydb::Tablet::V1::TabletService::Service {
public:
    Ydb::Tablet::RestartTabletRequest RestartRequest;
    Ydb::Tablet::ExecuteTabletMiniKQLRequest ExecuteRequest;
    Ydb::Tablet::ExecuteTabletMiniKQLResponse ExecuteResponse;

    grpc::Status RestartTablet(grpc::ServerContext*, const Ydb::Tablet::RestartTabletRequest* request,
        Ydb::Tablet::RestartTabletResponse* response) override
    {
        RestartRequest = *request;
        response->set_status(Ydb::StatusIds::SUCCESS);
        return grpc::Status::OK;
    }

    grpc::Status ExecuteTabletMiniKQL(grpc::ServerContext*, const Ydb::Tablet::ExecuteTabletMiniKQLRequest* request,
        Ydb::Tablet::ExecuteTabletMiniKQLResponse* response) override
    {
        ExecuteRequest = *request;
        *response = ExecuteResponse;
        return grpc::Status::OK;
    }
};

class TTabletFixture {
public:
    TTabletFixture() {
        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &Port);
        builder.RegisterService(&Service);
        Server = builder.BuildAndStart();
        UNIT_ASSERT(Server);
        Service.ExecuteResponse.set_status(Ydb::StatusIds::SUCCESS);
    }

    TTabletService Service;
    int Port = 0;
    std::unique_ptr<grpc::Server> Server;
};

void RedirectTabletOutput(const TFile& file) {
    TFileHandle handle(file.GetHandle());
    Y_DEFER { handle.Release(); };
    UNIT_ASSERT(handle.Duplicate2Posix(1) != -1);
}

TString RunTablet(TVector<TString> args, int port = 0) {
    args.insert(args.begin(), {"admin", "tablet"});
    TVector<char*> argv;
    for (auto& arg : args) {
        argv.push_back(arg.Detach());
    }
    TClientCommand::TConfig config(argv.size(), argv.data());
    config.Address = TStringBuilder() << "127.0.0.1:" << port;
    config.EnableSsl = false;
    config.SkipDiscovery = true;
    config.AssumeYes = true;
    TCommandAdmin command;
    static_cast<TClientCommand&>(command).PropagateFlags({});
    command.Prepare(config);
    UNIT_ASSERT(config.AllowEmptyDatabase);

    Cout.Flush();
    TFile saved = Duplicate(stdout);
    TTempFileHandle captured;
    Y_DEFER {
        Cout.Flush();
        RedirectTabletOutput(saved);
    };
    RedirectTabletOutput(captured);
    UNIT_ASSERT_VALUES_EQUAL(command.ValidateAndRun(config), EXIT_SUCCESS);
    Cout.Flush();
    return TFileInput(captured.Name()).ReadAll();
}

} // namespace

Y_UNIT_TEST_SUITE(TabletCli) {
    Y_UNIT_TEST(RestartWithoutDatabase) {
        TTabletFixture fixture;
        UNIT_ASSERT(RunTablet({"restart", "72057594046678944", "--timeout", "5s"}, fixture.Port).empty());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Service.RestartRequest.tablet_id(), 72057594046678944ULL);
    }

    Y_UNIT_TEST(ExecuteProgram) {
        TTabletFixture fixture;
        auto* value = fixture.Service.ExecuteResponse.mutable_result();
        value->mutable_type()->set_type_id(Ydb::Type::UINT32);
        value->mutable_value()->set_uint32_value(42);
        const auto output = RunTablet({"execute", "123", "--program", "example program"}, fixture.Port);
        UNIT_ASSERT_VALUES_EQUAL(output, "42\n");
        UNIT_ASSERT_VALUES_EQUAL(fixture.Service.ExecuteRequest.tablet_id(), 123);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Service.ExecuteRequest.program(), "example program");
        UNIT_ASSERT(!fixture.Service.ExecuteRequest.dry_run());
    }

    Y_UNIT_TEST(ExecuteWithNonFiniteNumbers) {
        TTabletFixture fixture;
        auto* result = fixture.Service.ExecuteResponse.mutable_result();
        auto* tuple = result->mutable_type()->mutable_tuple_type();
        constexpr double inf = std::numeric_limits<double>::infinity();
        for (const double value : {1.5, std::numeric_limits<double>::quiet_NaN(), inf, -inf}) {
            tuple->add_elements()->set_type_id(Ydb::Type::FLOAT);
            result->mutable_value()->add_items()->set_float_value(static_cast<float>(value));
            tuple->add_elements()->set_type_id(Ydb::Type::DOUBLE);
            result->mutable_value()->add_items()->set_double_value(value);
        }
        const auto output = RunTablet({"execute", "123", "--program", "example program"}, fixture.Port);
        UNIT_ASSERT_VALUES_EQUAL(output, "[1.5,1.5,\"nan\",\"nan\",\"inf\",\"inf\",\"-inf\",\"-inf\"]\n");
    }

    Y_UNIT_TEST(ExecuteWithNestedVoidAndVariant) {
        TTabletFixture fixture;
        auto* result = fixture.Service.ExecuteResponse.mutable_result();
        auto* type = result->mutable_type()->mutable_struct_type();
        auto* x = type->add_members();
        x->set_name("x");
        x->mutable_type()->set_void_type(google::protobuf::NULL_VALUE);
        result->mutable_value()->add_items();

        auto* y = type->add_members();
        y->set_name("y");
        auto* alternatives = y->mutable_type()->mutable_variant_type()->mutable_tuple_items();
        alternatives->add_elements()->set_type_id(Ydb::Type::UTF8);
        alternatives->add_elements()->set_type_id(Ydb::Type::UINT32);
        auto* variant = result->mutable_value()->add_items();
        variant->set_variant_index(1);
        variant->mutable_nested_value()->set_uint32_value(42);

        const auto output = RunTablet({"execute", "123", "--program", "example program"}, fixture.Port);
        UNIT_ASSERT_VALUES_EQUAL(output, "{\"x\":\"Void\",\"y\":[1,42]}\n");
    }

    Y_UNIT_TEST(ExecuteWithOptionalVariant) {
        TTabletFixture fixture;
        auto* result = fixture.Service.ExecuteResponse.mutable_result();
        auto* item = result->mutable_type()->mutable_optional_type()->mutable_item();
        auto* alternatives = item->mutable_variant_type()->mutable_tuple_items();
        alternatives->add_elements()->set_type_id(Ydb::Type::UTF8);
        alternatives->add_elements()->set_type_id(Ydb::Type::UINT32);
        result->mutable_value()->set_variant_index(1);
        result->mutable_value()->mutable_nested_value()->set_uint32_value(42);
        UNIT_ASSERT_VALUES_EQUAL(RunTablet({"execute", "123", "--program", "example program"}, fixture.Port), "[1,42]\n");

        result->mutable_value()->set_null_flag_value(google::protobuf::NULL_VALUE);
        UNIT_ASSERT_VALUES_EQUAL(RunTablet({"execute", "123", "--program", "example program"}, fixture.Port), "null\n");
    }

    Y_UNIT_TEST(ExecuteWithNullVariantPayload) {
        TTabletFixture fixture;
        auto* result = fixture.Service.ExecuteResponse.mutable_result();
        auto* item = result->mutable_type()->mutable_optional_type()->mutable_item();
        auto* alternatives = item->mutable_variant_type()->mutable_tuple_items();
        auto* inner = alternatives->add_elements()->mutable_variant_type()->mutable_tuple_items();
        inner->add_elements()->set_type_id(Ydb::Type::UINT32);
        inner->add_elements()->set_type_id(Ydb::Type::UTF8);
        alternatives->add_elements()->set_type_id(Ydb::Type::UINT32);
        alternatives->add_elements()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UTF8);
        auto* variant = result->mutable_value()->mutable_nested_value();
        variant->set_variant_index(2);
        variant->mutable_nested_value()->set_null_flag_value(google::protobuf::NULL_VALUE);
        UNIT_ASSERT_VALUES_EQUAL(RunTablet({"execute", "123", "--program", "example program"}, fixture.Port), "[2,null]\n");
    }

    Y_UNIT_TEST(ExecuteFromFileWithDryRun) {
        TTabletFixture fixture;
        TTempFileHandle file;
        const TString program = "multi-line\nprogram\n";
        file.Write(program.data(), program.size());
        UNIT_ASSERT(RunTablet({"execute", "123", "--file", file.Name(), "--dry-run"}, fixture.Port).empty());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Service.ExecuteRequest.program(), program);
        UNIT_ASSERT(fixture.Service.ExecuteRequest.dry_run());
    }

    Y_UNIT_TEST(RejectInvalidArguments) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunTablet({"restart", "0"}), TMisuseException, "positive integer");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunTablet({"restart", "invalid"}), TMisuseException, "positive integer");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunTablet({"restart", "18446744073709551616"}), TMisuseException, "positive integer");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunTablet({"execute", "123"}), TMisuseException, "--program or --file");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunTablet({"execute", "123", "--program", "p", "--file", "f"}),
            yexception, "can't appear together");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunTablet({"scheme-tx", "123"}), yexception, "Invalid command");
    }

    Y_UNIT_TEST(ReportServerErrors) {
        TTabletFixture fixture;
        fixture.Service.ExecuteResponse.set_status(Ydb::StatusIds::UNAUTHORIZED);
        UNIT_ASSERT_EXCEPTION(RunTablet({"execute", "123", "--program", "p"}, fixture.Port),
            NStatusHelpers::TYdbErrorException);
    }
}

} // namespace NYdb::NConsoleClient
