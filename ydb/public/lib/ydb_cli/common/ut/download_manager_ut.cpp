#include <ydb/public/lib/ydb_cli/common/download_manager.h>
#include <ydb/public/lib/ydb_cli/common/progress_bar.h>

#include <library/cpp/testing/common/scope.h>
#include <library/cpp/testing/mock_server/server.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/folder/tempdir.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/system/sysstat.h>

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
        TBytesProgressBar progress;
        const auto download = DownloadFile(releaseUrl + "2", file, [&](ui64 downloaded, ui64 total) {
            UNIT_ASSERT_VALUES_EQUAL(total, Payload.size());
            UNIT_ASSERT(downloaded >= progress.GetDownloadedBytes() && downloaded <= total);
            if (!progress.GetTotalBytes()) {
                progress.SetTotal(total);
            }
            progress.SetProgress(downloaded);
        });
        UNIT_ASSERT_C(download.Success, download.ErrorMessage);
        UNIT_ASSERT_VALUES_EQUAL(download.BytesDownloaded, Payload.size());
        UNIT_ASSERT_VALUES_EQUAL(progress.GetTotalBytes(), Payload.size());
        UNIT_ASSERT_VALUES_EQUAL(progress.GetDownloadedBytes(), Payload.size());
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(file).ReadAll(), Payload);

        const auto missing = DownloadFile(releaseUrl + "3", file);
        UNIT_ASSERT(!missing.Success);
        UNIT_ASSERT_STRING_CONTAINS(missing.ErrorMessage, "404");
    }

#if defined(_unix_)
    SIMPLE_UNIT_FORKED_TEST(ProxyDownloadPreservesQueryAndDestinationAcrossRetries) {
        TTempDir dir;
        const auto curl = (dir.Path() / "curl").GetPath();
        // Keep curl local and exercise the shell boundary with a URL query and a space in the path.
        {
            TFileOutput script(curl);
            script << R"sh(#!/bin/sh
while [ "$#" -gt 0 ]; do
    case "$1" in
        -o) output=$2; shift ;;
        --connect-timeout) timeout=$2; shift ;;
        -f) fail=1 ;;
        -L) follow=1 ;;
        *) url=$1 ;;
    esac
    shift
done
[ "$timeout" = 7 ] && [ "$follow" = 1 ] && [ "$fail" = 1 ] || exit 2
[ "$url" = 'https://127.0.0.1:1/release?version=2&os=linux' ] || exit 22
printf 'release' > "$output"
)sh";
        }
        UNIT_ASSERT_VALUES_EQUAL(Chmod(curl.c_str(), S_IRWXU), 0);
        NTesting::TScopedEnvironment proxy{{
            {"PATH", dir.Name()}, {"HTTP_PROXY", ""}, {"http_proxy", ""},
            {"HTTPS_PROXY", "http://127.0.0.1:1"}, {"https_proxy", ""},
        }};
        const auto file = (dir.Path() / "new release").GetPath();
        const auto download = [&](const TString& version) {
            return DownloadFile("https://127.0.0.1:1/release?version=" + version + "&os=linux",
                                file, {}, TDuration::Seconds(7));
        };

        const auto missing = download("1");
        UNIT_ASSERT(!missing.Success);
        UNIT_ASSERT_STRING_CONTAINS(missing.ErrorMessage, "curl failed with exit code 22");
        UNIT_ASSERT(!TFsPath(file).Exists());

        const auto release = download("2");
        UNIT_ASSERT_C(release.Success, release.ErrorMessage);
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(file).ReadAll(), "release");
    }
#endif
}
} // namespace NYdb::NConsoleClient
