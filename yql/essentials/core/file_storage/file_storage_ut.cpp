#include "file_storage.h"
#include <yql/essentials/core/file_storage/impl/file_storage.h>

#include <yql/essentials/utils/test_http_server/test_http_server.h>
#include <yql/essentials/core/file_storage/proto/file_storage.pb.h>
#include <yql/essentials/core/file_storage/http_download/http_download.h>
#include <yql/essentials/core/file_storage/download/download_limiter.h>
#include <yql/essentials/core/file_storage/download/download_output_file_stream.h>
#include <yql/essentials/utils/fetch/proto/fetch_config.pb.h>
#include <yql/essentials/utils/fetch/fetch.h>

#include <library/cpp/threading/future/future.h>
#include <library/cpp/threading/future/async.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <library/cpp/testing/common/scope.h>
#include <library/cpp/protobuf/util/pb_io.h>

#include <util/generic/size_literals.h>
#include <util/stream/file.h>
#include <util/stream/str.h>
#include <util/system/env.h>
#include <util/system/shellcommand.h>
#include <util/system/tempfile.h>
#include <util/thread/pool.h>
#include <util/system/file_lock.h>
#include <util/system/guard.h>
#include <util/system/mutex.h>
#include <util/datetime/base.h>
#include <util/system/fs.h>

using namespace NYql;
using namespace NThreading;

Y_UNIT_TEST_SUITE(TFileStorageTests) {

TString ReadFileContent(const TString& path) {
    return TIFStream(path).ReadAll();
}

TFileStoragePtr CreateTestFS(TFileStorageConfig params = {}, const TFetchConfig* httpCfg = nullptr) {
    if (httpCfg) {
        TStringStream strCfg;
        SerializeToTextFormat(*httpCfg, strCfg);
        (*params.MutableDownloaderConfig())["http"] = strCfg.Str();
    }

    return CreateFileStorage(params);
}

std::unique_ptr<TTestHttpServer> CreateTestHttpServer() {
    TPortManager pm;
    const ui16 port = pm.GetPort();
    auto result = std::make_unique<TTestHttpServer>(port);
    result->Start();

    return result;
}

void RemoveUrlMeta(const TFsPath& root) {
    TVector<TFsPath> children;
    root.List(children);

    auto it = FindIf(children, [](auto& c) {
        return c.GetExtension() == "url_meta";
    });

    UNIT_ASSERT(it != children.end());
    it->DeleteIfExists();
}

TString MakeWeakETag(const TString& strongETag) {
    return "W/" + strongETag;
}

class TTestDownloader: public NFS::IDownloader {
public:
    TVector<TDownloadLimiter> Limiters;

    bool Accept(const THttpURL&) override {
        return true;
    }

    std::tuple<NFS::TDataProvider, TString, TString> Download(const THttpURL&, const TString&, const TString& etag, const TString&, TDownloadLimiter limiter) override {
        const auto guard = Guard(Mutex_);
        Limiters.push_back(limiter);
        if (etag == "content") {
            return {};
        }
        auto provider = [limiter](const TFsPath& path) {
            TDownloadOutputFileStream output(TFile(path, CreateAlways | WrOnly | Seq), limiter);
            output.Write("ABC");
            output.Finish();
            return std::make_pair(ui64{3}, TString("902fbdd2b1df0c4f70b4a5d23525e932"));
        };
        return {provider, "content", {}};
    }

private:
    TMutex Mutex_;
};

Y_UNIT_TEST(DownloadLimitSharedByAsyncRequestsAndCacheHits) {
    TFileStorageConfig params;
    params.SetDownloadBandwidthLimitBytes(100);
    params.SetThreads(2);
    auto downloader = MakeIntrusive<TTestDownloader>();
    auto storage = CreateAsyncFileStorage(params, {downloader});
    auto first = storage->PutUrlAsync("http://test/first", {});
    auto second = storage->PutUrlAsync("http://test/second", {});
    UNIT_ASSERT_VALUES_EQUAL(ReadFileContent(first.GetValueSync()->GetPath()), "ABC");
    UNIT_ASSERT_VALUES_EQUAL(ReadFileContent(second.GetValueSync()->GetPath()), "ABC");
    auto cached = storage->PutUrl("http://test/first", {});
    UNIT_ASSERT_VALUES_EQUAL(ReadFileContent(cached->GetPath()), "ABC");
    UNIT_ASSERT_VALUES_EQUAL(downloader->Limiters.size(), 3);
    for (const auto& limiter : downloader->Limiters) {
        UNIT_ASSERT_VALUES_EQUAL(limiter.GetQuota(1), 1);
    }
    UNIT_ASSERT_VALUES_EQUAL(downloader->Limiters.front().GetQuota(100), 91);
}

Y_UNIT_TEST(DefaultDownloadLimitUsesMaximumQuota) {
    UNIT_ASSERT_VALUES_EQUAL(TFileStorageConfig().GetDownloadBandwidthLimitBytes(), 0);
    auto downloader = MakeIntrusive<TTestDownloader>();
    auto storage = CreateFileStorage({}, {downloader});
    UNIT_ASSERT_VALUES_EQUAL(ReadFileContent(storage->PutUrl("http://test/file", {})->GetPath()), "ABC");
    UNIT_ASSERT_VALUES_EQUAL(downloader->Limiters.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(downloader->Limiters.front().GetQuota(Max<size_t>()), Max<size_t>() - 3);
}

void CheckHttpDownloadLimiter(bool fakeChecksums) {
    NTesting::TScopedEnvironment localMode("YQL_LOCAL", fakeChecksums ? "1" : "0");
    auto server = CreateTestHttpServer();
    server->SetRequestHandler([](const auto&) { return TTestHttpServer::TReply::Ok("ABC"); });
    auto limiter = TDownloadLimiter(NSize::TSize(100_B));
    auto downloader = MakeHttpDownloader({});
    auto [provider, etag, lastModified] = downloader->Download(ParseURL(server->GetUrl()), {}, {}, {}, limiter);
    TTempFileHandle file;
    const auto [size, md5] = provider(file.GetName());
    UNIT_ASSERT_VALUES_EQUAL(size, 3);
    UNIT_ASSERT_VALUES_EQUAL(md5, fakeChecksums ? "" : "902fbdd2b1df0c4f70b4a5d23525e932");
    UNIT_ASSERT_VALUES_EQUAL(ReadFileContent(file.GetName()), "ABC");
    UNIT_ASSERT_VALUES_EQUAL(limiter.GetQuota(100), 97);
}

Y_UNIT_TEST(HttpDownloadUsesLimiter) {
    CheckHttpDownloadLimiter(false);
}

Y_UNIT_TEST(HttpDownloadUsesLimiterWithFakeChecksums) {
    CheckHttpDownloadLimiter(true);
}

Y_UNIT_TEST(PutUrlNoTokenNoETag) {
    auto server = CreateTestHttpServer();

    int downloadCount = 0;
    TString currentContent = "ABC";
    server->SetRequestHandler([&](auto& request) {
        UNIT_ASSERT_VALUES_EQUAL(request.OAuthToken, "");
        ++downloadCount;
        return TTestHttpServer::TReply::Ok(currentContent);
    });

    TFileStoragePtr fs = CreateTestFS();

    auto url = server->GetUrl();
    auto link1 = fs->PutUrl(url, {});
    currentContent = "UNUSED FILE"; // just to be just second download will drop data
    auto link2 = fs->PutUrl(url, {});

    UNIT_ASSERT_VALUES_EQUAL(2, downloadCount); // assume file was not consumed completely second time
    UNIT_ASSERT_VALUES_EQUAL(link1->GetStorageFileName(), link2->GetStorageFileName());
    const TString abcMd5 = "902fbdd2b1df0c4f70b4a5d23525e932";
    UNIT_ASSERT_VALUES_EQUAL(link1->GetMd5(), abcMd5);
    UNIT_ASSERT_VALUES_EQUAL(link1->GetMd5(), link2->GetMd5());
    UNIT_ASSERT_VALUES_UNEQUAL(link1->GetPath(), link2->GetPath());

    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link1->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link2->GetPath()));
}

Y_UNIT_TEST(PutUrlNoAccessForBadToken) {
    auto server = CreateTestHttpServer();

    TString okToken = "TOKEN_1";
    TString badToken = "TOKEN_2";

    server->SetRequestHandler([&](auto& request) {
        if (request.OAuthToken != okToken) {
            return TTestHttpServer::TReply::Forbidden();
        }

        const TString content = "ABC";
        return TTestHttpServer::TReply::Ok(content);
    });

    TFileStoragePtr fs = CreateTestFS();

    auto url = server->GetUrl();

    UNIT_ASSERT_EXCEPTION_CONTAINS(fs->PutUrl(url, badToken), std::exception, "Failed to fetch url");

    auto link1 = fs->PutUrl(url, okToken);
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link1->GetPath()));

    // still no access, we downloaded resource though
    UNIT_ASSERT_EXCEPTION_CONTAINS(fs->PutUrl(url, badToken), std::exception, "Failed to fetch url");
}

Y_UNIT_TEST(PutUrlETagChange) {
    auto server = CreateTestHttpServer();

    TString currentETag = "TAG_1";
    TString currentContent = "ABC";

    int downloadCount = 0;
    server->SetRequestHandler([&](auto& request) {
        if (request.IfNoneMatch == currentETag) {
            return TTestHttpServer::TReply::NotModified(currentETag);
        }

        ++downloadCount;
        return TTestHttpServer::TReply::OkETag(currentContent, currentETag);
    });

    TFileStoragePtr fs = CreateTestFS();

    auto url = server->GetUrl();

    auto link1 = fs->PutUrl(url, {});
    auto link2 = fs->PutUrl(url, {});

    UNIT_ASSERT_VALUES_EQUAL(1, downloadCount);

    // change etag:
    currentETag = "TAG_2";
    currentContent = "XYZPQAZWSXEDC"; // change length as well

    auto link3 = fs->PutUrl(url, {});
    auto link4 = fs->PutUrl(url, {});
    UNIT_ASSERT_VALUES_EQUAL(2, downloadCount);

    // check contents:
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link1->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link2->GetPath()));

    UNIT_ASSERT_VALUES_EQUAL("XYZPQAZWSXEDC", ReadFileContent(link3->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("XYZPQAZWSXEDC", ReadFileContent(link4->GetPath()));
    UNIT_ASSERT_VALUES_UNEQUAL(link1->GetMd5(), link3->GetMd5());
    UNIT_ASSERT_VALUES_EQUAL(link3->GetMd5(), link4->GetMd5());
}

Y_UNIT_TEST(PutUrlLastModifiedChange) {
    auto server = CreateTestHttpServer();

    TString currentLastModified = "Wed, 05 Jun 2019 13:39:26 GMT";
    TString currentContent = "ABC";

    int downloadCount = 0;
    server->SetRequestHandler([&](auto& request) {
        if (request.IfModifiedSince == currentLastModified) {
            return TTestHttpServer::TReply::NotModified({}, currentLastModified);
        }

        ++downloadCount;
        return TTestHttpServer::TReply::OkLastModified(currentContent, currentLastModified);
    });

    TFileStoragePtr fs = CreateTestFS();

    auto url = server->GetUrl();

    auto link1 = fs->PutUrl(url, {});
    auto link2 = fs->PutUrl(url, {});

    UNIT_ASSERT_VALUES_EQUAL(1, downloadCount);

    // change LastModified:
    currentLastModified = "Wed, 06 Jun 2019 13:39:26 GMT";
    currentContent = "XYZPQAZWSXEDC"; // change length as well

    auto link3 = fs->PutUrl(url, {});
    auto link4 = fs->PutUrl(url, {});
    UNIT_ASSERT_VALUES_EQUAL(2, downloadCount);

    // check contents:
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link1->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link2->GetPath()));

    UNIT_ASSERT_VALUES_EQUAL("XYZPQAZWSXEDC", ReadFileContent(link3->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("XYZPQAZWSXEDC", ReadFileContent(link4->GetPath()));
    UNIT_ASSERT_VALUES_UNEQUAL(link1->GetMd5(), link3->GetMd5());
    UNIT_ASSERT_VALUES_EQUAL(link3->GetMd5(), link4->GetMd5());
}

Y_UNIT_TEST(PutUrlETagChangeButNoSupportForIfNoneMatch) {
    auto server = CreateTestHttpServer();

    TString currentETag = "TAG_1";
    TString currentContent = "ABC";

    int downloadCount = 0;
    server->SetRequestHandler([&](auto& request) {
        Y_UNUSED(request);
        ++downloadCount;
        return TTestHttpServer::TReply::OkETag(currentContent, currentETag);
    });

    TFileStoragePtr fs = CreateTestFS();

    auto url = server->GetUrl();

    auto link1 = fs->PutUrl(url, {});
    auto link2 = fs->PutUrl(url, {});

    UNIT_ASSERT_VALUES_EQUAL(2, downloadCount);

    // change etag:
    currentETag = "TAG_2";
    currentContent = "XYZPQAZWSXEDC"; // change length as well

    auto link3 = fs->PutUrl(url, {});
    auto link4 = fs->PutUrl(url, {});
    UNIT_ASSERT_VALUES_EQUAL(4, downloadCount);

    // check contents:
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link1->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link2->GetPath()));

    UNIT_ASSERT_VALUES_EQUAL("XYZPQAZWSXEDC", ReadFileContent(link3->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("XYZPQAZWSXEDC", ReadFileContent(link4->GetPath()));
    UNIT_ASSERT_VALUES_UNEQUAL(link1->GetMd5(), link3->GetMd5());
    UNIT_ASSERT_VALUES_EQUAL(link3->GetMd5(), link4->GetMd5());
}

Y_UNIT_TEST(FileLockTest) {
    auto server = CreateTestHttpServer();

    TString currentETag = "TAG_1";
    TString currentContent = "ABC";

    TFileStoragePtr fs = CreateTestFS();
    int downloadCount = 0;

    server->SetRequestHandler([&](auto& request) {
        Y_UNUSED(request);
        TVector<TString> locks;
        (fs->GetRoot() / "locks").ListNames(locks);
        TVector<TString> fileStorageLocks;
        for (auto lock : locks) {
            if (lock.Contains("file_storage")) {
                fileStorageLocks.push_back(lock);
            }
        }
        UNIT_ASSERT_EQUAL(1, fileStorageLocks.size());
        downloadCount++;
        return TTestHttpServer::TReply::OkETag(currentContent, currentETag);
    });

    auto url = server->GetUrl();

    auto link1 = fs->PutUrl(url, {});
    auto link2 = fs->PutUrl(url, {});
    UNIT_ASSERT_GE(downloadCount, 1);
}

Y_UNIT_TEST(ParallelDownload) {
    TSimpleThreadPool threadPool;
    threadPool.Start(12);

    auto server = CreateTestHttpServer();
    TFileStoragePtr fs = CreateTestFS();

    TString currentETag = "TAG_1";
    TString currentContent = "ABC";

    std::atomic<int> downloadCount = 0;
    std::atomic<int> notModifiedCount = 0;
    server->SetRequestHandler([&](const NYql::TTestHttpServer::TRequest& request) {
        Sleep(TDuration::Seconds(1));

        if (request.IfNoneMatch == currentETag) {
            notModifiedCount++;
            return TTestHttpServer::TReply::NotModified(currentETag);
        }
        downloadCount++;
        return TTestHttpServer::TReply::OkETag(currentContent, currentETag);
    });

    auto url = server->GetUrl();
    auto slowAsyncDowloading = [&]() {
        auto link1 = fs->PutUrl(url, {});
        return;
    };

    NThreading::TFuture<void> future1 = NThreading::Async(slowAsyncDowloading, threadPool);
    NThreading::TFuture<void> future2 = NThreading::Async(slowAsyncDowloading, threadPool);
    future1.Wait();
    future2.Wait();
    UNIT_ASSERT_EQUAL(downloadCount, 1);
    UNIT_ASSERT_EQUAL(notModifiedCount, 1);
}

Y_UNIT_TEST(PutUrlWeakETagChange) {
    auto server = CreateTestHttpServer();

    TString currentETag = "TAG_1";
    TString currentContent = "ABC";

    int downloadCount = 0;
    server->SetRequestHandler([&](auto& request) {
        if (request.IfNoneMatch == currentETag) {
            return TTestHttpServer::TReply::NotModified(MakeWeakETag(currentETag));
        }

        ++downloadCount;
        return TTestHttpServer::TReply::OkETag(currentContent, MakeWeakETag(currentETag));
    });

    TFileStoragePtr fs = CreateTestFS();

    auto url = server->GetUrl();

    auto link1 = fs->PutUrl(url, {});
    auto link2 = fs->PutUrl(url, {});

    UNIT_ASSERT_VALUES_EQUAL(1, downloadCount);

    // change etag:
    currentETag = "TAG_2";
    currentContent = "XYZPQAZWSXEDC"; // change length as well

    auto link3 = fs->PutUrl(url, {});
    auto link4 = fs->PutUrl(url, {});
    UNIT_ASSERT_VALUES_EQUAL(2, downloadCount);

    // check contents:
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link1->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link2->GetPath()));

    UNIT_ASSERT_VALUES_EQUAL("XYZPQAZWSXEDC", ReadFileContent(link3->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("XYZPQAZWSXEDC", ReadFileContent(link4->GetPath()));
}

Y_UNIT_TEST(SecondPutUrlNoETagButFileRemoved) {
    auto server = CreateTestHttpServer();

    int downloadCount = 0;
    TString currentContent = "ABC";
    server->SetRequestHandler([&](auto& request) {
        UNIT_ASSERT(!request.IfNoneMatch);
        ++downloadCount;
        return TTestHttpServer::TReply::Ok(currentContent);
    });

    TFileStoragePtr fs = CreateTestFS();

    auto url = server->GetUrl();
    auto link1 = fs->PutUrl(url, {});

    auto storageFile = fs->GetRoot() / link1->GetStorageFileName();
    storageFile.DeleteIfExists();

    auto link2 = fs->PutUrl(url, {});

    UNIT_ASSERT_VALUES_EQUAL(2, downloadCount);
    UNIT_ASSERT_VALUES_EQUAL(link1->GetStorageFileName(), link2->GetStorageFileName());
    UNIT_ASSERT_VALUES_UNEQUAL(link1->GetPath(), link2->GetPath());

    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link1->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link2->GetPath()));
}

Y_UNIT_TEST(SecondPutUrlETagButFileRemoved) {
    auto server = CreateTestHttpServer();

    int downloadCount = 0;
    TString currentETag = "TAG_1";
    TString currentContent = "ABC";
    server->SetRequestHandler([&](auto& request) {
        UNIT_ASSERT(!request.IfNoneMatch);
        ++downloadCount;
        return TTestHttpServer::TReply::OkETag(currentContent, currentETag);
    });

    TFileStoragePtr fs = CreateTestFS();

    auto url = server->GetUrl();
    auto link1 = fs->PutUrl(url, {});

    auto storageFile = fs->GetRoot() / link1->GetStorageFileName();
    storageFile.DeleteIfExists();

    auto link2 = fs->PutUrl(url, {});

    UNIT_ASSERT_VALUES_EQUAL(2, downloadCount);
    UNIT_ASSERT_VALUES_EQUAL(link1->GetStorageFileName(), link2->GetStorageFileName());
    UNIT_ASSERT_VALUES_UNEQUAL(link1->GetPath(), link2->GetPath());

    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link1->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link2->GetPath()));
}

Y_UNIT_TEST(SecondPutUrlETagButMetaRemoved) {
    auto server = CreateTestHttpServer();

    int downloadCount = 0;
    TString currentETag = "TAG_1";
    TString currentContent = "ABC";
    server->SetRequestHandler([&](auto& request) {
        UNIT_ASSERT(!request.IfNoneMatch);
        ++downloadCount;
        return TTestHttpServer::TReply::OkETag(currentContent, currentETag);
    });

    TFileStoragePtr fs = CreateTestFS();

    auto url = server->GetUrl();
    auto link1 = fs->PutUrl(url, {});

    RemoveUrlMeta(fs->GetRoot());

    auto link2 = fs->PutUrl(url, {});

    UNIT_ASSERT_VALUES_EQUAL(2, downloadCount);
    UNIT_ASSERT_VALUES_EQUAL(link1->GetStorageFileName(), link2->GetStorageFileName());
    UNIT_ASSERT_VALUES_EQUAL(link1->GetMd5(), link2->GetMd5());
    UNIT_ASSERT_VALUES_UNEQUAL(link1->GetPath(), link2->GetPath());

    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link1->GetPath()));
    UNIT_ASSERT_VALUES_EQUAL("ABC", ReadFileContent(link2->GetPath()));
}

Y_UNIT_TEST(Md5ForPutFiles) {
    TString currentContent = "ABC";

    TFileStoragePtr fs = CreateTestFS();

    TTempFileHandle h1;
    h1.Write("ABC", 3);
    const TString abcMd5 = "902fbdd2b1df0c4f70b4a5d23525e932";
    // no hardlinks to existing file in storage
    auto link1 = fs->PutInline("ABCD");
    auto link2 = fs->PutFile(h1.GetName());

    // hardlinks
    TTempFileHandle h2;
    h2.Write("ABCD", 4);
    auto link3 = fs->PutInline("ABC");
    auto link4 = fs->PutFile(h2.GetName());

    UNIT_ASSERT_VALUES_EQUAL(link1->GetMd5(), link4->GetMd5());
    UNIT_ASSERT_VALUES_EQUAL(link1->GetStorageFileName(), link4->GetStorageFileName());
    UNIT_ASSERT_VALUES_UNEQUAL(link1->GetPath(), link4->GetPath());

    UNIT_ASSERT_VALUES_EQUAL(link2->GetMd5(), link3->GetMd5());
    UNIT_ASSERT_VALUES_EQUAL(link2->GetStorageFileName(), link3->GetStorageFileName());
    UNIT_ASSERT_VALUES_UNEQUAL(link2->GetPath(), link3->GetPath());

    UNIT_ASSERT_VALUES_UNEQUAL(link1->GetMd5(), link2->GetMd5());
    UNIT_ASSERT_VALUES_UNEQUAL(link3->GetMd5(), link4->GetMd5());
}

Y_UNIT_TEST(NoUrlDownloadRetryOnBadCode) {
    auto server = CreateTestHttpServer();

    int downloadCount = 0;
    TString currentContent = "ABC";
    server->SetRequestHandler([&](auto& request) {
        UNIT_ASSERT(!request.IfNoneMatch);
        ++downloadCount;
        return TTestHttpServer::TReply::Forbidden();
    });

    TFileStorageConfig params;
    params.SetRetryCount(3);
    TFileStoragePtr fs = CreateTestFS(params);

    auto url = server->GetUrl();

    UNIT_ASSERT_EXCEPTION_CONTAINS(fs->PutUrl(url, {}), std::exception, "FileStorage: Failed to download file by URL");
    // currently this test does not work and we retry even if forbidden code is returned
    // todo: optimize this
    UNIT_ASSERT_VALUES_EQUAL(3, downloadCount);
}

void CheckPutEmptyFiles(bool throttling) {
    auto server = CreateTestHttpServer();

    TString currentETag = "TAG_1";
    TString currentContent = "";

    server->SetRequestHandler([&](auto&) {
        return TTestHttpServer::TReply::OkETag(currentContent, currentETag, 0);
    });

    TFileStorageConfig params;
    params.SetDownloadBandwidthLimitBytes(throttling ? 1 : 0);
    TFileStoragePtr fs = CreateTestFS(params);

    auto url = server->GetUrl();

    auto link1 = fs->PutUrl(url, {});
    auto link2 = fs->PutInline("");

    TTempFileHandle tmpFile;
    auto link3 = fs->PutFile(tmpFile.GetName());
    const TString emptyStringMd5 = "d41d8cd98f00b204e9800998ecf8427e";

    for (auto link : {link1, link2, link3}) {
        UNIT_ASSERT_VALUES_EQUAL("", ReadFileContent(link->GetPath()));
        UNIT_ASSERT_VALUES_EQUAL(emptyStringMd5, link->GetMd5());
    }
}

Y_UNIT_TEST(PutEmptyFiles) {
    CheckPutEmptyFiles(false);
}

Y_UNIT_TEST(PutEmptyFilesWithDownloadLimit) {
    CheckPutEmptyFiles(true);
}

void CheckBadContentLength(bool throttling) {
    auto server = CreateTestHttpServer();

    int downloadCount = 0;
    TString currentContent = "ABC";
    server->SetRequestHandler([&](auto&) {
        ++downloadCount;
        return TTestHttpServer::TReply::Ok(currentContent, 10);
    });

    TFileStorageConfig params;
    params.SetRetryCount(3);
    params.SetDownloadBandwidthLimitBytes(throttling ? 100 : 0);
    TFileStoragePtr fs = CreateTestFS(params);

    auto url = server->GetUrl();

    UNIT_ASSERT_EXCEPTION_CONTAINS(fs->PutUrl(url, {}), std::exception, "Size mismatch while downloading url http");
    UNIT_ASSERT_VALUES_EQUAL(3, downloadCount);
}

Y_UNIT_TEST(BadContentLength) {
    CheckBadContentLength(false);
}

Y_UNIT_TEST(BadContentLengthWithDownloadLimit) {
    CheckBadContentLength(true);
}

Y_UNIT_TEST(SocketTimeout) {
    auto server = CreateTestHttpServer();

    server->SetRequestHandler([&](auto&) {
        Sleep(TDuration::Seconds(2));
        return TTestHttpServer::TReply::Ok("ABC");
    });

    TFetchConfig httpCfg;
    httpCfg.SetTimeoutMs(1000);
    TFileStorageConfig params;
    TFileStoragePtr fs = CreateTestFS(params, &httpCfg);

    auto url = server->GetUrl();
    UNIT_ASSERT_EXCEPTION_CONTAINS(fs->PutUrl(url, {}), std::exception, "can not read from socket input stream");
}

Y_UNIT_TEST(PutFileStrippedWithBandwidthLimit) {
    const TString externalUtilsDirectory = BinaryPath("yql/essentials/core/file_storage/external_utils");
    const TString pvPath = (TFsPath(externalUtilsDirectory) / "pv").GetPath();
    TShellCommand pvVersion(pvPath, {"--version"});
    pvVersion.Run().Wait();
    UNIT_ASSERT_VALUES_EQUAL_C(pvVersion.GetExitCode(), 0, pvVersion.GetError());
    TShellCommand stripVersion((TFsPath(externalUtilsDirectory) / "strip").GetPath(), {"--version"});
    stripVersion.Run().Wait();
    UNIT_ASSERT_VALUES_EQUAL_C(stripVersion.GetExitCode(), 0, stripVersion.GetError());
    NTesting::TScopedEnvironment path("PATH", externalUtilsDirectory + ":" + GetEnv("PATH"));

    TTempFileHandle testFile;
    NFs::Copy("/proc/self/exe", testFile.GetName());

    TFileStorageConfig paramsNoLimit;
    TFileStoragePtr fsNoLimit = CreateFileStorage(paramsNoLimit);
    auto linkNoLimit = fsNoLimit->PutFileStripped(testFile.GetName());

    UNIT_ASSERT(linkNoLimit);
    UNIT_ASSERT(!linkNoLimit->GetStorageFileName().empty());

    const ui64 strippedSize = linkNoLimit->GetSize();
    UNIT_ASSERT_GT(strippedSize, 0);

    const TString bandwidthLimitStr = TStringBuilder() << strippedSize;
    const TDuration expectedTransferDuration = TDuration::Seconds(1);

    TFileStorageConfig paramsWithLimit;
    paramsWithLimit.SetStripBandwidthLimit(bandwidthLimitStr);
    TFileStoragePtr fsWithLimit = CreateFileStorage(paramsWithLimit);
    TInstant startWithLimit = TInstant::Now();
    auto linkWithLimit = fsWithLimit->PutFileStripped(testFile.GetName());
    TDuration timeWithLimit = TInstant::Now() - startWithLimit;

    UNIT_ASSERT(linkWithLimit);
    UNIT_ASSERT(!linkWithLimit->GetStorageFileName().empty());
    UNIT_ASSERT_EQUAL(linkNoLimit->GetMd5(), linkWithLimit->GetMd5());
    UNIT_ASSERT_GT(timeWithLimit, expectedTransferDuration * 0.8);
}
} // Y_UNIT_TEST_SUITE(TFileStorageTests)
