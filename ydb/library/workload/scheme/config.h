#pragma once

#include <util/generic/string.h>

#include <optional>

namespace NYdbWorkload::NScheme {

inline constexpr ui32 MAX_IN_FLIGHT_OPERATIONS = 256;
// Bound per-object preflight state and scheduling queues in the CLI.
inline constexpr ui32 MAX_WORKLOAD_OBJECTS = 1'000'000;

enum class EObjectType { Table, Topic };

struct TGroupConfig {
    ui32 Count = 0;
    ui32 InitialCount = 0;
    ui32 Partitions = 0;
    ui32 AlterBatchSize = 1;
};

struct TObject {
    EObjectType Type;
    TString Path;
    ui32 Partitions;
    ui32 AlterBatchSize;
};

struct TConfig {
    TString Path;
    ui32 CreateConcurrency = 1;
    ui32 AlterConcurrency = 1;
    ui32 DescribeConcurrency = 0;
    ui32 ListConcurrency = 0;
    std::optional<TGroupConfig> Tables;
    std::optional<TGroupConfig> Topics;
    std::optional<ui32> InitMaxInFlight;

    ui32 InitConcurrency() const;
    ui64 TotalConcurrency() const;
    ui64 ObjectCount() const;
    ui64 InitialObjectCount() const;
    TObject Object(ui64 index) const;
    TObject InitialObject(ui64 index) const;
};

// Only explicitly supplied CLI options override YAML fields.
struct TConfigOverrides {
    std::optional<TString> Path;
    std::optional<TString> TableCount;
    std::optional<TString> TopicCount;
    std::optional<TString> TablePartitions;
    std::optional<TString> TopicPartitions;
    std::optional<TString> InitMaxInFlight;
    std::optional<TString> CreateMaxInFlight;
    std::optional<TString> AlterMaxInFlight;
    std::optional<TString> DescribeMaxInFlight;
    std::optional<TString> ListMaxInFlight;
};

TConfig ParseConfig(const TString& yaml, const TConfigOverrides& overrides = {});

} // namespace NYdbWorkload::NScheme
