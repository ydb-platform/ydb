#pragma once

#include "storage.h"

#include <library/cpp/threading/future/future.h>

#include <util/folder/path.h>
#include <util/generic/ptr.h>
#include <util/generic/string.h>

namespace NYql {

class TFileStorageConfig;

class IFileStorage: public TThrRefBase {
public:
    ~IFileStorage() override = default;
    virtual TFileLinkPtr PutFile(const TString& file, const TString& outFileName = {}) = 0;
    virtual TFileLinkPtr PutFileStripped(const TString& file, const TString& originalMd5 = {}) = 0;
    virtual TFileLinkPtr PutInline(const TString& data) = 0;
    virtual TFileLinkPtr PutUrl(const TString& url, const TString& token) = 0;
    // async versions
    virtual NThreading::TFuture<TFileLinkPtr> PutFileAsync(const TString& file, const TString& outFileName = {}) = 0;
    virtual NThreading::TFuture<TFileLinkPtr> PutInlineAsync(const TString& data) = 0;
    virtual NThreading::TFuture<TFileLinkPtr> PutUrlAsync(const TString& url, const TString& token) = 0;

    virtual TFsPath GetRoot() const = 0;
    virtual TFsPath GetTemp() const = 0;
    virtual TFsPath GetLockFilePath(const TString& lockName) const = 0;
    virtual const TFileStorageConfig& GetConfig() const = 0;
};

using TFileStoragePtr = TIntrusivePtr<IFileStorage>;

} // namespace NYql
