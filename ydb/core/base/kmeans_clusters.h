#pragma once

#include <ydb/core/scheme/scheme_tablecell.h>

namespace Ydb::Table {
    class VectorIndexSettings;
    class KMeansTreeSettings;
}

namespace NKikimr::NTableIndex::NKMeans {
    using TClusterId = ui64;
}

namespace NKikimr::NKMeans {

inline constexpr ui32 MinHnswM = 2;
inline constexpr ui32 MaxHnswM = 100;
inline constexpr ui32 MaxHnswEfConstruction = 1000;
inline constexpr ui32 DefaultHnswEfSearch = 15;
inline constexpr ui32 MaxHnswEfSearch = 1000;

class IClusters {
public:
    virtual ~IClusters() = default;

    virtual void SetRound(ui32 round) = 0;

    virtual TString Debug() const = 0;

    virtual const TVector<TString>& GetClusters() const = 0;

    virtual const TVector<ui64>& GetClusterSizes() const = 0;

    virtual const TVector<ui64>& GetNextClusterSizes() const = 0;

    virtual void SetClusterSize(ui32 num, ui64 size) = 0;

    virtual void Clear() = 0;

    virtual bool SetClusters(TVector<TString> && newClusters) = 0;

    virtual bool RecomputeClusters() = 0;

    virtual bool NextRound() = 0;

    virtual void RemoveEmptyClusters() = 0;

    virtual void FindClusters(const TStringBuf embedding, std::vector<std::pair<ui32, double>>& clusters, size_t n, double skipRatio) = 0;

    virtual void FindClusters(TConstArrayRef<TStringBuf> centroids, const TStringBuf embedding, std::vector<std::pair<ui32, double>>& clusters, size_t n, double skipRatio) = 0;

    virtual void FindClusters(TConstArrayRef<TCell> centroids, const TStringBuf embedding, std::vector<std::pair<ui32, double>>& clusters, size_t n, double skipRatio) = 0;

    virtual std::optional<ui32> FindCluster(const TStringBuf embedding) = 0;

    virtual std::optional<ui32> FindCluster(TArrayRef<const TCell> row, ui32 embeddingPos) = 0;

    virtual double CalcDistance(const TStringBuf a, const TStringBuf b) = 0;

    virtual void AggregateToCluster(ui32 pos, const TArrayRef<const char>& embedding, ui64 weight = 1) = 0;

    virtual bool IsExpectedFormat(const TArrayRef<const char>& data) = 0;

    virtual TString FormatError(const TArrayRef<const char>& data) = 0;

    virtual TString GetEmptyRow() const = 0;
};

ui8 GetVectorFormat(const Ydb::Table::VectorIndexSettings& settings);

// Return geometry settings for routing/ranking without changing graph construction settings.
Ydb::Table::VectorIndexSettings MakeDistanceSettings(Ydb::Table::VectorIndexSettings settings);

enum class EClustersMode {
    Accumulate,
    AssignOnly,
};

bool IsCosineMetric(const Ydb::Table::VectorIndexSettings& settings);

// The inputs must use the same validated vector format and dimension.
double CalcSquaredEuclideanDistance(TStringBuf a, TStringBuf b);
float CalcCosineSimilarity(TStringBuf a, TStringBuf b);

std::unique_ptr<IClusters> CreateClusters(const Ydb::Table::VectorIndexSettings& settings, ui32 maxRounds, TString& error,
    EClustersMode mode = EClustersMode::Accumulate);

// Auto-detect vector type and dimension from target vector when settings have dimension=0
std::unique_ptr<IClusters> CreateClustersAutoDetect(Ydb::Table::VectorIndexSettings settings, const TStringBuf& targetVector, ui32 maxRounds, TString& error);

bool ValidateSettings(const Ydb::Table::VectorIndexSettings& settings, TString& error);
bool ValidateSettings(const Ydb::Table::KMeansTreeSettings& settings, TString& error);

bool ValidateSettingsPartial(const Ydb::Table::VectorIndexSettings& settings, TString& error);
bool ValidateSettingsPartial(const Ydb::Table::KMeansTreeSettings& settings, TString& error);

// HNSW's single-level routing may consist of a single cluster.
bool ValidateHnswSettings(const Ydb::Table::KMeansTreeSettings& settings, TString& error);
bool ValidateHnswSettingsPartial(const Ydb::Table::KMeansTreeSettings& settings, TString& error);

bool AutoSelectHnswSettings(Ydb::Table::KMeansTreeSettings& settings, ui64 dataSizeBytes, TString& error);
bool FillHnswSetting(Ydb::Table::KMeansTreeSettings& settings, const TString& nameLower, const TString& value, TString& error);

ui64 ComputeOptimalClusters(ui64 levels, ui64 searchWidth, ui64 rowCount, double avgClustersPerVector);
double ComputeEfficiencyScore(ui64 levels, ui64 clusters, ui64 searchWidth, ui64 rowCount, double avgClustersPerVector);

void AutoSelectKMeansSettings(Ydb::Table::KMeansTreeSettings& settings, ui64 rowCount, bool isPrefixed = false);
ui32 ComputeAdaptiveK(ui64 prefixRowCount, ui32 levels, ui32 overlapClusters, ui32 maxClusters);
bool AutoSelectVectorSettings(Ydb::Table::VectorIndexSettings& settings, const TStringBuf& embedding);
bool NeedsVectorSettingsAutoSelect(const Ydb::Table::VectorIndexSettings& settings);

bool FillSetting(Ydb::Table::KMeansTreeSettings& settings, const TString& nameLower, const TString& value, TString& error);
void FilterOverlapRows(TVector<TSerializedCellVec>& rows, size_t distancePos, ui32 overlapClusters, double overlapRatio);
void FilterOverlapRows(TVector<std::pair<NTableIndex::NKMeans::TClusterId, double>>& rowClusters, ui32 overlapClusters, double overlapRatio);

}
