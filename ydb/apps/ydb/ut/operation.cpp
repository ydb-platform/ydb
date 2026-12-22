#include "mock_env.h"

#include <ydb/public/api/grpc/ydb_operation_v1.grpc.pb.h>
#include <ydb/public/api/protos/draft/ydb_backup.pb.h>
#include <ydb/public/api/protos/draft/ydb_tablet.pb.h>
#include <ydb/public/api/protos/ydb_export.pb.h>
#include <ydb/public/api/protos/ydb_import.pb.h>
#include <ydb/public/api/protos/ydb_query.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <util/string/split.h>
#include <util/string/strip.h>

#include <algorithm>
#include <initializer_list>

namespace {

class TOperationService : public TMockGrpcServiceBase<Ydb::Operation::V1::OperationService::Service> {
public:
    grpc::Status ListOperations(grpc::ServerContext*, const Ydb::Operations::ListOperationsRequest* request,
                                Ydb::Operations::ListOperationsResponse* response) override {
        CHECK_EXP(request->kind() == Kind, "Unexpected kind: " << request->kind());
        CHECK_EXP(request->page_token() == PageToken, "Unexpected page token: " << request->page_token());
        if (PageSize) {
            CHECK_EXP(request->page_size() == PageSize, "Unexpected page size: " << request->page_size());
        }
        *response = Page;
        response->set_status(Ydb::StatusIds::SUCCESS);
        return grpc::Status::OK;
    }

    grpc::Status GetOperation(grpc::ServerContext*, const Ydb::Operations::GetOperationRequest* request,
                              Ydb::Operations::GetOperationResponse* response) override {
        CHECK_EXP(request->id() == Detail.id(), "Unexpected operation: " << request->id());
        *response->mutable_operation() = Detail;
        return grpc::Status::OK;
    }

    TString Kind;
    TString PageToken;
    ui64 PageSize = 0;
    Ydb::Operations::ListOperationsResponse Page;
    Ydb::Operations::Operation Detail;
};

class TOperationFixture : public TCliTestFixture {
    void AddServices() override {
        TCliTestFixture::AddServices();
        AddService<TOperationService>();
    }

protected:
    TString List(const TString& kind, ui64 pageSize = 0, const TString& token = {}) {
        auto& service = Service<TOperationService>();
        service.Kind = kind;
        service.PageSize = pageSize;
        service.PageToken = token;
        TList<TString> args = {"-e", GetEndpoint(), "-d", GetDatabase(), "operation", "list", kind};
        if (pageSize) {
            args.push_back("--page-size");
            args.push_back(ToString(pageSize));
        }
        if (token) {
            args.push_back("--page-token");
            args.push_back(token);
        }
        return RunCli(args);
    }

    TString Get(const TString& id) {
        return RunCli({"-e", GetEndpoint(), "-d", GetDatabase(), "operation", "get", id});
    }
};

// Match values by column name in the same row as the requested operation.
void CheckOperationRow(const TString& output, const TString& id,
                       std::initializer_list<std::pair<TStringBuf, TStringBuf>> expected) {
    TVector<TStringBuf> header;
    for (const auto& line : StringSplitter(output).Split('\n')) {
        auto cells = StringSplitter(line.Token()).SplitByString("│").SkipEmpty().ToList<TStringBuf>();
        if (cells.size() < 2) {
            continue;
        }
        for (auto& cell : cells) {
            cell = StripString(cell);
        }
        if (cells.front() == "id") {
            header = std::move(cells);
        } else if (cells.front() == id) {
            UNIT_ASSERT_VALUES_EQUAL_C(cells.size(), header.size(), output);
            for (const auto& [name, value] : expected) {
                const auto it = std::find(header.begin(), header.end(), name);
                UNIT_ASSERT_C(it != header.end(), output);
                UNIT_ASSERT_VALUES_EQUAL_C(cells[it - header.begin()], value, output);
            }
            return;
        }
    }
    UNIT_FAIL("Missing operation " << id << " in " << output);
}

} // namespace

Y_UNIT_TEST_SUITE(DataOperations) {
    Y_UNIT_TEST_F(FindImportOnNextPageAndDiagnoseIndexFailure, TOperationFixture) {
        auto& service = Service<TOperationService>();
        Ydb::Import::ImportFromS3Metadata metadata;
        auto* settings = metadata.mutable_settings();
        settings->set_endpoint("s3.example.org");
        settings->set_bucket("nightly");
        settings->set_description("Restore orders");
        settings->set_number_of_retries(3);
        for (const auto* name : {"orders", "customers"}) {
            auto* item = settings->add_items();
            item->set_source_prefix(name);
            item->set_destination_path(TStringBuilder() << "/Root/" << name);
        }
        metadata.set_progress(Ydb::Import::ImportProgress::PROGRESS_TRANSFER_DATA);
        auto* orders = metadata.add_items_progress();
        orders->set_parts_total(6);
        orders->set_parts_completed(2);
        // The size of the second item isn't known yet. A percentage would be misleading.
        auto* customers = metadata.add_items_progress();
        auto* op = service.Page.add_operations();
        op->set_id("ydb://import/8?id=20&kind=s3");
        op->mutable_metadata()->PackFrom(metadata);
        service.Page.set_next_page_token("older+imports=");
        const auto first = List("import/s3", 1);
        UNIT_ASSERT_STRING_CONTAINS(first, "ydb://import/8?id=20&kind=s3");
        UNIT_ASSERT_STRING_CONTAINS(first, "Next page token: older+imports=");
        UNIT_ASSERT(!first.Contains("%"));

        // The older import is building indexes. Progress is weighted by the number of parts.
        customers->set_parts_total(2);
        customers->set_parts_completed(1);
        metadata.set_progress(Ydb::Import::ImportProgress::PROGRESS_BUILD_INDEXES);
        const TString id = "ydb://import/8?id=19&kind=s3";
        op->set_id(id);
        op->mutable_metadata()->PackFrom(metadata);
        service.Page.clear_next_page_token();
        const auto second = List("import/s3", 1, "older+imports=");
        UNIT_ASSERT_STRING_CONTAINS(second, id);
        UNIT_ASSERT_STRING_CONTAINS(second, "37.50%");
        UNIT_ASSERT_STRING_CONTAINS(second, "nightly");
        UNIT_ASSERT_STRING_CONTAINS(second, "destination: /Root/orders");
        UNIT_ASSERT(!second.Contains("Next page token"));

        // Fail while building an index. The CLI must print diagnostics even with a nonzero exit code.
        service.Detail = *op;
        service.Detail.set_ready(true);
        service.Detail.set_status(Ydb::StatusIds::PRECONDITION_FAILED);
        service.Detail.add_issues()->set_message("Duplicate customer email");
        service.Detail.set_created_by("loader");
        service.Detail.mutable_create_time()->set_seconds(1704067200);
        service.Detail.mutable_end_time()->set_seconds(1704067260);
        ExpectFail();
        const auto failed = Get(id);
        UNIT_ASSERT_STRING_CONTAINS(failed, "PRECONDITION_FAILED");
        UNIT_ASSERT_STRING_CONTAINS(failed, "Duplicate customer email");
        UNIT_ASSERT_STRING_CONTAINS(failed, "Description: Restore orders");
        UNIT_ASSERT_STRING_CONTAINS(failed, "Number of retries: 3");
        UNIT_ASSERT_STRING_CONTAINS(failed, "Created by: loader");
        UNIT_ASSERT_STRING_CONTAINS(failed, "Create time: 2024-01-01T00:00:00");
        UNIT_ASSERT_STRING_CONTAINS(failed, "End time: 2024-01-01T00:01:00");
    }

    Y_UNIT_TEST_F(TrackSnapshotUpload, TOperationFixture) {
        auto& service = Service<TOperationService>();
        const TString id = "ydb://export/6?id=30&kind=s3";
        auto* op = service.Page.add_operations();
        op->set_id(id);
        Ydb::Export::ExportToS3Metadata metadata;
        auto* settings = metadata.mutable_settings();
        settings->set_endpoint("s3.example.org");
        settings->set_bucket("snapshots");
        settings->set_compression("zstd-3");
        settings->set_storage_class(Ydb::Export::ExportToS3Settings::STANDARD_IA);
        settings->set_include_index_data(true);
        auto* item = settings->add_items();
        item->set_source_path("/Root/orders");
        item->set_destination_prefix("daily/orders");
        metadata.set_progress(Ydb::Export::ExportProgress::PROGRESS_TRANSFER_DATA);
        op->mutable_metadata()->PackFrom(metadata);

        // A newly started transfer has no part counters yet.
        const auto listing = List("export/s3");
        CheckOperationRow(listing, id, {{"ready", "false"}, {"endpoint", "s3.example.org"}, {"bucket", "snapshots"}});
        UNIT_ASSERT(!listing.Contains("%"));

        auto* progress = metadata.add_items_progress();
        progress->set_parts_total(8);
        progress->set_parts_completed(5);
        service.Detail = *op;
        service.Detail.mutable_metadata()->PackFrom(metadata);
        const auto details = Get(id);
        UNIT_ASSERT_STRING_CONTAINS(details, "62.50%");
        UNIT_ASSERT_STRING_CONTAINS(details, "source: /Root/orders");
        UNIT_ASSERT_STRING_CONTAINS(details, "destination: daily/orders");
        UNIT_ASSERT_STRING_CONTAINS(details, "Include index data: true");
        UNIT_ASSERT_STRING_CONTAINS(details, "StorageClass: STANDARD_IA");
        UNIT_ASSERT_STRING_CONTAINS(details, "Compression: zstd-3");
    }

    Y_UNIT_TEST_F(ReadLegacyYtExportWithoutSubkind, TOperationFixture) {
        // Old export links predate the kind parameter.
        auto& op = Service<TOperationService>().Detail;
        const TString id = "ydb://export/6?id=31";
        op.set_id(id);
        op.set_ready(true);
        op.set_status(Ydb::StatusIds::SUCCESS);
        Ydb::Export::ExportToYtMetadata metadata;
        metadata.set_progress(Ydb::Export::ExportProgress::PROGRESS_DONE);
        auto* settings = metadata.mutable_settings();
        settings->set_host("yt.example.org");
        settings->set_port(8443);
        settings->set_use_type_v3(true);
        settings->set_description("Historical orders");
        settings->set_number_of_retries(2);
        auto* item = settings->add_items();
        item->set_source_path("/Root/orders");
        item->set_destination_path("//archive/orders");
        op.mutable_metadata()->PackFrom(metadata);
        const auto output = Get(id);
        CheckOperationRow(output, id, {{"status", "SUCCESS"}, {"yt proxy", "yt.example.org:8443"}});
        UNIT_ASSERT_STRING_CONTAINS(output, "destination: //archive/orders");
        UNIT_ASSERT_STRING_CONTAINS(output, "Description: Historical orders");
        UNIT_ASSERT_STRING_CONTAINS(output, "TypeV3: true");
        UNIT_ASSERT_STRING_CONTAINS(output, "Number of retries: 2");
    }

    Y_UNIT_TEST_F(TrackCompactionBeforeAnalyzingTables, TOperationFixture) {
        auto& service = Service<TOperationService>();
        auto* op = service.Page.add_operations();
        const TString compactId = "ydb://compaction/13?id=50";
        op->set_id(compactId);
        Ydb::Table::CompactMetadata compact;
        compact.set_path("/Root/orders");
        compact.set_cascade(true);
        compact.set_max_shards_in_flight(2);
        compact.set_shards_total(8);
        compact.set_shards_done(3);
        compact.set_progress(37.5);
        compact.set_state(Ydb::Table::CompactState::STATE_IN_PROGRESS);
        op->mutable_metadata()->PackFrom(compact);
        CheckOperationRow(List("compaction"), compactId, {
            {"table", "/Root/orders"}, {"cascade", "true"}, {"max inflight", "2"},
            {"total", "8"}, {"done", "3"}, {"progress", "37.50%"},
        });

        compact.set_state(Ydb::Table::CompactState::STATE_DONE);
        compact.set_shards_done(8);
        compact.set_progress(100);
        service.Detail.set_id(compactId);
        service.Detail.set_ready(true);
        service.Detail.set_status(Ydb::StatusIds::SUCCESS);
        service.Detail.mutable_metadata()->PackFrom(compact);
        CheckOperationRow(Get(compactId), compactId, {{"status", "SUCCESS"}, {"done", "8"}, {"progress", "100.00%"}});

        const TString analyzeId = "ydb://analyze/15?id=51";
        op->set_id(analyzeId);
        Ydb::Table::AnalyzeMetadata analyze;
        analyze.add_paths("/Root/orders");
        analyze.add_paths("/Root/items");
        analyze.add_done_paths("/Root/orders");
        analyze.add_in_progress_paths("/Root/items");
        analyze.set_state(Ydb::Table::AnalyzeState::STATE_IN_PROGRESS);
        analyze.set_progress(50);
        op->mutable_metadata()->PackFrom(analyze);
        CheckOperationRow(List("analyze"), analyzeId, {
            {"paths", "/Root/orders;/Root/items"}, {"in_progress", "/Root/items"},
            {"done", "/Root/orders"}, {"progress", "50.00%"},
        });

        // A failed analysis must still identify the table whose statistics are up to date.
        analyze.clear_in_progress_paths();
        analyze.set_state(Ydb::Table::AnalyzeState::STATE_FAILED);
        service.Detail.set_id(analyzeId);
        service.Detail.set_status(Ydb::StatusIds::SCHEME_ERROR);
        service.Detail.mutable_metadata()->PackFrom(analyze);
        service.Detail.add_issues()->set_message("Table /Root/items was dropped");
        ExpectFail();
        const auto error = Get(analyzeId);
        CheckOperationRow(error, analyzeId, {{"status", "SCHEME_ERROR"}, {"done", "/Root/orders"}, {"in_progress", ""}});
        UNIT_ASSERT_STRING_CONTAINS(error, "Table /Root/items was dropped");
    }

    Y_UNIT_TEST_F(CancelledReassignmentReportsPartialCompletion, TOperationFixture) {
        auto& op = Service<TOperationService>().Detail;
        const TString id = "ydb://reassigntablets/17?id=71";
        op.set_id(id);
        op.set_ready(true);
        op.set_status(Ydb::StatusIds::CANCELLED);
        Ydb::Tablet::ReassignTabletsMetadata metadata;
        metadata.set_selected_tablets(125);
        metadata.set_completed_tablets(47);
        op.mutable_metadata()->PackFrom(metadata);
        ExpectFail();
        CheckOperationRow(Get(id), id, {{"status", "CANCELLED"}, {"selected tablets", "125"}, {"completed tablets", "47"}});
    }

    Y_UNIT_TEST_F(CheckIndexBuildAfterImport, TOperationFixture) {
        auto& service = Service<TOperationService>();
        Ydb::Table::IndexBuildMetadata index;
        index.set_state(Ydb::Table::IndexBuildState::STATE_TRANSFERING_DATA);
        index.set_progress(62.5);
        auto* description = index.mutable_description();
        description->set_path("/Root/orders");
        description->mutable_index()->set_name("by_customer");
        description->mutable_index()->add_index_columns("customer_id");
        description->mutable_index()->mutable_global_index();
        auto* op = service.Page.add_operations();
        op->set_id("ydb://buildindex/7?id=42");
        op->mutable_metadata()->PackFrom(index);
        const auto output = List("buildindex");
        UNIT_ASSERT_STRING_CONTAINS(output, "/Root/orders");
        UNIT_ASSERT_STRING_CONTAINS(output, "by_customer");
        UNIT_ASSERT_STRING_CONTAINS(output, "62.50%");
    }

    Y_UNIT_TEST_F(TrackBackupCollectionAndRestore, TOperationFixture) {
        auto& service = Service<TOperationService>();
        auto* op = service.Page.add_operations();
        auto checkProgress = [&](const TString& kind, const TString& id, const auto& metadata) {
            op->set_id(id);
            op->mutable_metadata()->PackFrom(metadata);
            const auto output = List(kind);
            UNIT_ASSERT_STRING_CONTAINS(output, id);
            UNIT_ASSERT_STRING_CONTAINS(output, ToString(metadata.progress_percent()) + "%");
        };

        Ydb::Backup::BackupMetadata full;
        full.set_progress(Ydb::Backup::BackupProgress::PROGRESS_TRANSFER_DATA);
        full.set_progress_percent(85);
        checkProgress("fullbackup", "ydb://fullbackup/14?id=71", full);

        Ydb::Backup::IncrementalBackupMetadata delta;
        delta.set_progress(Ydb::Backup::BackupProgress::PROGRESS_TRANSFER_DATA);
        delta.set_progress_percent(60);
        const TString deltaId = "ydb://incbackup/11?id=72";
        checkProgress("incbackup", deltaId, delta);
        service.Detail = *op;
        delta.set_progress(Ydb::Backup::BackupProgress::PROGRESS_DONE);
        service.Detail.mutable_metadata()->PackFrom(delta);
        service.Detail.set_ready(true);
        service.Detail.set_status(Ydb::StatusIds::SUCCESS);
        const auto snapshot = Get(deltaId);
        UNIT_ASSERT_STRING_CONTAINS(snapshot, "SUCCESS");
        UNIT_ASSERT(!snapshot.Contains("%"));

        Ydb::Backup::RestoreMetadata restore;
        restore.set_progress(Ydb::Backup::RestoreProgress::PROGRESS_TRANSFER_DATA);
        restore.set_progress_percent(25);
        checkProgress("restore", "ydb://restore/12?id=73", restore);

        // A terminal operation must not show stale progress from the transfer phase.
        service.Detail = *op;
        restore.set_progress(Ydb::Backup::RestoreProgress::PROGRESS_DONE);
        service.Detail.mutable_metadata()->PackFrom(restore);
        service.Detail.set_ready(true);
        service.Detail.set_status(Ydb::StatusIds::SUCCESS);
        const auto completed = Get("ydb://restore/12?id=73");
        UNIT_ASSERT_STRING_CONTAINS(completed, "SUCCESS");
        UNIT_ASSERT(!completed.Contains("%"));
    }

    Y_UNIT_TEST_F(IdentifyFailedScriptAmongRunningJobs, TOperationFixture) {
        auto& service = Service<TOperationService>();
        Ydb::Query::ExecuteScriptMetadata script;
        script.set_exec_mode(Ydb::Query::EXEC_MODE_EXECUTE);
        script.set_execution_id("load-orders");
        script.set_exec_status(Ydb::Query::EXEC_STATUS_RUNNING);
        auto* running = service.Page.add_operations();
        running->set_id("ydb://scriptexec/9?id=load-orders");
        running->mutable_metadata()->PackFrom(script);

        script.set_execution_id("load-returns");
        script.set_exec_status(Ydb::Query::EXEC_STATUS_FAILED);
        auto* failed = service.Page.add_operations();
        failed->set_id("ydb://scriptexec/9?id=load-returns");
        failed->set_ready(true);
        failed->set_status(Ydb::StatusIds::SCHEME_ERROR);
        failed->add_issues()->set_message("Missing returns table");
        failed->mutable_metadata()->PackFrom(script);

        const auto listing = List("scriptexec");
        CheckOperationRow(listing, "ydb://scriptexec/9?id=load-orders", {
            {"execution_id", "load-orders"}, {"exec_status", "running"}, {"exec_mode", "execute"}, {"ready", "false"},
        });
        CheckOperationRow(listing, "ydb://scriptexec/9?id=load-returns", {
            {"execution_id", "load-returns"}, {"exec_status", "failed"}, {"exec_mode", "execute"}, {"status", "SCHEME_ERROR"},
        });
        service.Detail = *failed;
        ExpectFail();
        const auto details = Get("ydb://scriptexec/9?id=load-returns");
        UNIT_ASSERT_STRING_CONTAINS(details, "Missing returns table");
        UNIT_ASSERT_STRING_CONTAINS(details, "load-returns");
        UNIT_ASSERT(!details.Contains("load-orders"));
    }
}
