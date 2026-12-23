#include "kv_body_store.h"

#include "wasm/native_host.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/folder/dirut.h>
#include <util/folder/path.h>
#include <util/generic/guid.h>
#include <util/system/fs.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::METADATA_PROVIDER

namespace NKikimr::NUdfStore {

//
// TKvBodyReadActor
//

void TKvBodyReadActor::Bootstrap() {
    if (!Manifest.empty() && Uid.empty()) {
        ReplyError(TStringBuilder() << "Missing upload UID for native host '" << Name << "'");
        return;
    }
    if (ExpectedSize == 0) {
        ReplyError(TStringBuilder() << "UDF '" << Name << "' has zero size in metadata");
        return;
    }
    if (Manifest.empty() ? !IsSafeUdfFileName(Name) : !NWasm::IsValidNativeModuleName(Name)) {
        ReplyError(TStringBuilder() << "Invalid native UDF name '" << Name << "'");
        return;
    }
    Become(&TKvBodyReadActor::StateResolve);
    SendNavigateRequest();
}

void TKvBodyReadActor::SendNavigateRequest() {
    auto req = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
    auto& entry = req->ResultSet.emplace_back();
    entry.Path = SplitPath(VolumePath);
    entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByPath;
    entry.ShowPrivatePath = true;
    entry.SyncVersion = false;
    Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(req.Release()));
}

void TKvBodyReadActor::HandleNavigateResult(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
    NSchemeCache::TSchemeCacheNavigate* request = ev->Get()->Request.Get();

    if (request->ResultSet.size() != 1) {
        ReplyError("SchemeCache returned unexpected result set size");
        return;
    }

    auto& entry = request->ResultSet[0];
    if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
        ReplyError(TStringBuilder() << "SchemeCache resolve failed for path '" << VolumePath << "', status: " << static_cast<int>(entry.Status));
        return;
    }

    if (!entry.SolomonVolumeInfo) {
        ReplyError(TStringBuilder() << "Path '" << VolumePath << "' is not a KeyValue volume");
        return;
    }

    const auto& desc = entry.SolomonVolumeInfo->Description;
    if (desc.PartitionsSize() == 0) {
        ReplyError("KeyValue volume has no partitions");
        return;
    }

    // Use partition 0
    KVTabletId = desc.GetPartitions(0).GetTabletId();
    if (!KVTabletId) {
        ReplyError("Failed to get tablet ID for partition 0");
        return;
    }

    Become(&TKvBodyReadActor::StateRead);
    CreatePipeAndSendRead();
}

void TKvBodyReadActor::CreatePipeAndSendRead() {
    // Prepare the temp file for incremental writing.
    if (!NFs::Exists(OutputDir)) {
        NFs::MakeDirectoryRecursive(OutputDir);
    }

    // A native host generation needs a unique path even for a re-upload of
    // the same name. Otherwise dlopen can return a still-live old handle.
    if (!Manifest.empty()) {
        TmpFilePath = TFsPath(OutputDir) / ("host+" + CreateGuidAsString() + ".so");
    } else {
        TmpFilePath = (TFsPath(OutputDir) / Name).GetPath() + UdfTmpFileSuffix;
    }

    try {
        TmpFile = MakeHolder<TFile>(TmpFilePath, (Manifest.empty() ? CreateAlways : CreateNew) | WrOnly | Seq);
    } catch (const yexception& e) {
        ReplyError(TStringBuilder() << "Failed to open tmp file '" << TmpFilePath << "': " << e.what());
        return;
    }

    CurrentOffset = 0;
    Md5Ctx = MD5();

    NTabletPipe::TClientConfig cfg;
    cfg.RetryPolicy = { .RetryLimitCount = 3u };
    PipeClient = Register(NTabletPipe::CreateClient(SelfId(), KVTabletId, cfg));

    SendNextChunkRead();
}

void TKvBodyReadActor::SendNextChunkRead() {
    auto req = std::make_unique<TEvKeyValue::TEvRead>();
    req->Record.set_tablet_id(KVTabletId);
    req->Record.set_key(Manifest.empty() ? Name : NWasm::NativeHostKvKey(Uid));
    req->Record.set_offset(CurrentOffset);
    req->Record.set_size(ReadChunkSize);
    NTabletPipe::SendData(SelfId(), PipeClient, req.release());
    YDB_LOG_DEBUG("TKvBodyReadActor: sending read",
        {"keyName", Name},
        {"offset", CurrentOffset},
        {"size", ReadChunkSize});
}

void TKvBodyReadActor::HandleReadResponse(TEvKeyValue::TEvReadResponse::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    const auto status = record.status();

    // RSTATUS_NOT_FOUND at a non-zero offset means we've read past the end of
    // a value whose size is an exact multiple of ReadChunkSize.  Treat it as EOF.
    if (status == NKikimrKeyValue::Statuses::RSTATUS_NOT_FOUND && CurrentOffset > 0) {
        FinalizeAndSave();
        return;
    }

    if (status != NKikimrKeyValue::Statuses::RSTATUS_OK) {
        TString msg = TStringBuilder() << "KV read failed with status: " << static_cast<int>(status);
        if (!record.msg().empty()) {
            msg += " - " + record.msg();
        }
        CleanupTmpFile();
        ReplyError(msg);
        return;
    }

    // Extract the chunk data.
    TString chunk;
    if (ev->Get()->IsPayload()) {
        TRope rope = ev->Get()->GetBuffer();
        const TContiguousSpan span = rope.GetContiguousSpan();
        chunk = TString(span.data(), span.size());
    } else {
        chunk = record.value();
    }

    if (!chunk.empty()) {
        try {
            TmpFile->Write(chunk.data(), chunk.size());
        } catch (const yexception& e) {
            CleanupTmpFile();
            ReplyError(TStringBuilder() << "Failed to write to tmp file: " << e.what());
            return;
        }
        Md5Ctx.Update(chunk.data(), chunk.size());
        CurrentOffset += chunk.size();
    }

    // If we got fewer bytes than requested (or zero), this is the last chunk.
    if (chunk.size() < ReadChunkSize) {
        FinalizeAndSave();
    } else {
        SendNextChunkRead();
    }
}

void TKvBodyReadActor::FinalizeAndSave() {
    // Close the tmp file before renaming it to the final path.
    try {
        TmpFile->Close();
        TmpFile.Reset();
    } catch (const yexception& e) {
        CleanupTmpFile();
        ReplyError(TStringBuilder() << "Failed to close tmp file: " << e.what());
        return;
    }

    if (CurrentOffset != ExpectedSize) {
        YDB_LOG_ERROR("TKvBodyReadActor: size mismatch for UDF",
            {"name", Name},
            {"expected", ExpectedSize},
            {"actual", CurrentOffset});
        NFs::Remove(TmpFilePath);
        Send(ReplyTo, new TEvReadBodyResponse(false, Name, EUdfType::NATIVE_UNSAFE,
                          TStringBuilder() << "Size mismatch: expected=" << ExpectedSize << ", actual=" << CurrentOffset));
        PassAway();
        return;
    }

    // Verify MD5.
    char md5Buf[33];
    TString computedMd5 = Md5Ctx.End(md5Buf);

    if ((!Manifest.empty() || !Md5.empty()) && computedMd5 != Md5) {
        YDB_LOG_ERROR("TKvBodyReadActor: MD5 mismatch for UDF",
            {"name", Name},
            {"stored", Md5},
            {"computed", computedMd5});
        NFs::Remove(TmpFilePath);
        Send(ReplyTo, new TEvReadBodyResponse(false, Name, EUdfType::NATIVE_UNSAFE,
                          TStringBuilder() << "MD5 mismatch: stored=" << Md5 << ", computed=" << computedMd5));
        PassAway();
        return;
    }

    if (!Manifest.empty()) {
        try {
            auto result = std::make_unique<TEvReadBodyResponse>(true, Name, EUdfType::NATIVE_UNSAFE);
            result->NativeHost = NWasm::LoadNativeHostModule(std::exchange(TmpFilePath, {}), Name, Manifest);
            Send(ReplyTo, result.release());
            PassAway();
        } catch (const std::exception& e) {
            ReplyError(TStringBuilder() << "Failed to load native host '" << Name << "': " << e.what());
        }
        return;
    }

    TString finalPath = TFsPath(OutputDir) / Name;
    if (!NFs::Rename(TmpFilePath, finalPath)) {
        YDB_LOG_ERROR("TKvBodyReadActor: failed to rename tmp file for UDF",
            {"name", Name});
        NFs::Remove(TmpFilePath);
        Send(ReplyTo, new TEvReadBodyResponse(
                          false, Name, EUdfType::NATIVE_UNSAFE, TStringBuilder() << "Failed to rename tmp file to '" << finalPath << "'"));
        PassAway();
        return;
    }

    if (!LoadUdfIntoRegistry(finalPath)) {
        NFs::Remove(finalPath);
        Send(ReplyTo, new TEvReadBodyResponse(false, Name, EUdfType::NATIVE_UNSAFE,
                          TStringBuilder() << "Failed to load UDF '" << Name << "' into function registry"));
        PassAway();
        return;
    }

    YDB_LOG_INFO("TKvBodyReadActor: saved UDF",
        {"name", Name},
        {"currentOffset", CurrentOffset},
        {"finalPath", finalPath});

    Send(ReplyTo, new TEvReadBodyResponse(true, Name, EUdfType::NATIVE_UNSAFE));
    PassAway();
}

bool TKvBodyReadActor::LoadUdfIntoRegistry(const TString& finalPath) const {
    if (!FunctionRegistry) {
        YDB_LOG_ERROR("TKvBodyReadActor: function registry is not available for UDF",
            {"name", Name});
        return false;
    }

    NMiniKQL::TUdfModuleRemappings remappings;
    THashSet<TString> modules;
    try {
        FunctionRegistry->LoadUdfs(finalPath, remappings, 0, {}, &modules);
    } catch (const std::exception& e) {
        YDB_LOG_ERROR("TKvBodyReadActor: failed to load UDF into function",
            {"name", Name},
            {"registry", e.what()});
        return false;
    }

    if (modules.empty()) {
        YDB_LOG_ERROR("TKvBodyReadActor: no UDF modules were registered",
            {"finalPath", finalPath});
        return false;
    }

    YDB_LOG_INFO("TKvBodyReadActor: loaded UDF into function registry",
        {"name", Name},
        {"finalPath", finalPath});
    return true;
}

void TKvBodyReadActor::CleanupTmpFile() {
    if (TmpFile) {
        try {
            TmpFile->Close();
        } catch (...) {
        }
        TmpFile.Reset();
    }
    if (!TmpFilePath.empty()) {
        NFs::Remove(TmpFilePath);
    }
}

void TKvBodyReadActor::HandlePipeConnected(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
    if (ev->Get()->Status != NKikimrProto::OK) {
        CleanupTmpFile();
        ReplyError(TStringBuilder() << "Failed to connect to KV tablet " << KVTabletId);
    }
}

void TKvBodyReadActor::HandlePipeDestroyed(TEvTabletPipe::TEvClientDestroyed::TPtr& /*ev*/) {
    CleanupTmpFile();
    ReplyError(TStringBuilder() << "Connection to KV tablet " << KVTabletId << " was lost");
}

void TKvBodyReadActor::ReplyError(const TString& message) {
    YDB_LOG_ERROR("",
        {"TKvBodyReadActor", message});
    Send(ReplyTo, new TEvReadBodyResponse(false, Name, EUdfType::NATIVE_UNSAFE, message));
    PassAway();
}

void TKvBodyReadActor::PassAway() {
    if (PipeClient) {
        NTabletPipe::CloseClient(SelfId(), PipeClient);
        PipeClient = {};
    }
    NActors::TActorBootstrapped<TKvBodyReadActor>::PassAway();
}

}   // namespace NKikimr::NUdfStore
