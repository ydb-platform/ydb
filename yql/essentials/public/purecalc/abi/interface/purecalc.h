#pragma once

#include "worker.h"
#include <yql/essentials/public/udf/udf_counter.h>
#include <yql/essentials/public/udf/udf_registrator.h>
#include <yql/essentials/public/udf/service/dispatch/udf_service_dispatch.h>

namespace NYql::NPureCalc::NAbi {

struct TOutputStreamV1 {
    void* Context = nullptr;
    void (*Write)(void*, const char*, size_t) = nullptr;
};

enum class EProcessorMode: uint32_t {
    Min = 0,
    PullStream = Min,
    PullList = 1,
    PushStream = 2,
    Max = PushStream,
};
enum class EProgramOperation: uint32_t {
    Min = 0,
    UsedColumns = Min,
    InputSchema = 1,
    OutputSchema = 2,
    OutputSchemaByIndex = 3,
    OutputSchemaByName = 4,
    FullOutputSchema = 5,
    Issues = 6,
    CompiledProgram = 7,
    Max = CompiledProgram,
};

enum class ETranslationModeV1: uint32_t {
    Min = 0,
    SQL = Min,
    SExpr = 1,
    Mkql = 2,
    PG = 3,
    Max = PG,
};

enum class EUserDataTypeV1: uint32_t {
    Min = 0,
    Library = Min,
    File = 1,
    Udf = 2,
    Max = Udf,
};

enum class EUserDataDispositionV1: uint32_t {
    Min = 0,
    Inline = Min,
    Resource = 1,
    ResourceFile = 2,
    Url = 3,
    FileSystem = 4,
    Max = FileSystem,
};

enum class ELogPriorityV1: int32_t {
    Emergency = 0,
    Alert = 1,
    Critical = 2,
    Error = 3,
    Warning = 4,
    Notice = 5,
    Info = 6,
    Debug = 7,
    Resources = 8,
};

} // namespace NYql::NPureCalc::NAbi

struct TYqlPureCalcResult;
struct ArrowArray;
struct ArrowSchema;

struct TYqlPureCalcArrowDatumV1 {
    ArrowSchema* Schema;
    ArrowArray* Chunks;
    uint32_t ChunkCount;
    bool Scalar;
    bool Chunked;
};

extern "C" {
    // The descriptor array is borrowed for this call; descriptors and UDF code
    // must outlive the factory and its programs.
    TYqlPureCalcResult* YqlPureCalcCreateV1(const char*, size_t, NYql::NPureCalc::NAbi::TOutputStreamV1,
                                            NKikimr::NUdf::ICountersProvider*, NYql::NUdf::TUdfSymbolsExchange,
                                            const NYql::NUdf::TYqlUdfStaticLibrary* const*, size_t,
                                            NYql::NPureCalc::NAbi::TExceptionClassifierV1) noexcept;
    void YqlPureCalcFreeFactoryV1(void*) noexcept;
    TYqlPureCalcResult* YqlPureCalcAddUdfV1(void*, const char*, size_t, NKikimr::NUdf::IUdfModule*) noexcept;
    TYqlPureCalcResult* YqlPureCalcCountersV1(void*, NKikimr::NUdf::ICountersProvider*) noexcept;
    TYqlPureCalcResult* YqlPureCalcCompileV1(void*, const char*, size_t) noexcept;
    void YqlPureCalcFreeProgramV1(void*) noexcept;
    TYqlPureCalcResult* YqlPureCalcProgramV1(void*, const char*, size_t) noexcept;
    TYqlPureCalcResult* YqlPureCalcWorkerV1(void*) noexcept;
    TYqlPureCalcResult* YqlPureCalcLoggingV1(NYql::NPureCalc::NAbi::ELogPriorityV1, NYql::NPureCalc::NAbi::TOutputStreamV1,
                                             NYql::NPureCalc::NAbi::TExceptionClassifierV1) noexcept;
    void YqlPureCalcAllocatorV1(NKikimr::NMiniKQL::TAllocatorApiV1*) noexcept;
    void YqlPureCalcFreeResultV1(TYqlPureCalcResult*) noexcept;
    const char* YqlPureCalcResultV1(const TYqlPureCalcResult*, size_t*) noexcept;
    const char* YqlPureCalcErrorV1(const TYqlPureCalcResult*, size_t*) noexcept;
    bool YqlPureCalcIsCompileErrorV1(const TYqlPureCalcResult*) noexcept;
    NYql::NPureCalc::NAbi::EExceptionKindV1 YqlPureCalcExceptionKindV1(const TYqlPureCalcResult*) noexcept;
    void* YqlPureCalcTakeHandleV1(TYqlPureCalcResult*) noexcept;
    void* YqlPureCalcGetHandleV1(const TYqlPureCalcResult*) noexcept;
    int32_t YqlPureCalcSystemStatusV1(const TYqlPureCalcResult*) noexcept;
    TYqlPureCalcResult* YqlPureCalcImportArrowV1(NYql::NPureCalc::NAbi::TWorkerV1*, TYqlPureCalcArrowDatumV1*, NKikimr::NUdf::TUnboxedValue*) noexcept;
    TYqlPureCalcResult* YqlPureCalcExportArrowV1(const NKikimr::NUdf::TUnboxedValuePod*, bool) noexcept;
    TYqlPureCalcArrowDatumV1* YqlPureCalcArrowDatumV1(TYqlPureCalcResult*) noexcept;
}
