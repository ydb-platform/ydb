#include <ydb/public/lib/ydb_cli/common/download_manager.h>

#include <library/cpp/testing/common/scope.h>
#include <library/cpp/testing/mock_server/server.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/folder/tempdir.h>
#include <util/stream/file.h>
#include <util/string/builder.h>

namespace NYdb::NConsoleClient {
namespace {

constexpr TStringBuf Payload = "release\0payload"sv;

class TReleaseRequest : public TRequestReplier {
    bool DoReply(const TReplyParams& params) override {
        const TParsedHttpFull request(params.Input.FirstLine());
        if (request.Path != "/release" || request.Cgi != "version=2") {
            THttpResponse(HTTP_NOT_FOUND).OutTo(params.Output);
        } else if (request.Method == "HEAD") {
            params.Output << "HTTP/1.1 200 OK\r\nContent-Length: " << Payload.size() << "\r\n\r\n";
        } else {
            THttpResponse(HTTP_OK).SetContent(TString(Payload)).OutTo(params.Output);
        }
        return true;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TDownloadManagerTest) {
    Y_UNIT_TEST(DownloadsReleaseWithProgressAndReportsMissingVersion) {
        NTesting::TScopedEnvironment direct{{
            {"HTTP_PROXY", ""}, {"http_proxy", ""}, {"HTTPS_PROXY", ""}, {"https_proxy", ""},
        }};
        TPortManager ports;
        const auto port = ports.GetPort();
        NMock::TMockServer server(port, [] { return new TReleaseRequest; });
        const TString releaseUrl = TStringBuilder() << "http://localhost:" << port << "/release?version=";
        TTempDir dir;
        const auto file = (dir.Path() / "download").GetPath();
        ui64 progress = 0;
        const auto download = DownloadFile(releaseUrl + "2", file, [&](ui64 downloaded, ui64 total) {
            UNIT_ASSERT_VALUES_EQUAL(total, Payload.size());
            UNIT_ASSERT(downloaded >= progress && downloaded <= total);
            progress = downloaded;
        });
        UNIT_ASSERT_C(download.Success, download.ErrorMessage);
        UNIT_ASSERT_VALUES_EQUAL(download.BytesDownloaded, Payload.size());
        UNIT_ASSERT_VALUES_EQUAL(progress, Payload.size());
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(file).ReadAll(), Payload);

        const auto missing = DownloadFile(releaseUrl + "3", file);
        UNIT_ASSERT(!missing.Success);
        UNIT_ASSERT_STRING_CONTAINS(missing.ErrorMessage, "404");
    }
}
} // namespace NYdb::NConsoleClient
