#include "kqp_opt_stat_kqp.h"

namespace NKikimr::NKqp {

std::shared_ptr<TOptimizerStatistics> ApplyRowsHints(
    std::shared_ptr<TOptimizerStatistics>& inputStats,
    TVector<TString>& labels,
    TCardinalityHints hints
) {
    if (labels.size() != 1) {
        return inputStats;
    }

    for (auto h : hints.Hints) {
        if (h.JoinLabels.size() == 1 && h.JoinLabels == labels) {
            auto outputStats = std::make_shared<TOptimizerStatistics>(
                inputStats->Type,
                h.ApplyHint(inputStats->Nrows),
                inputStats->Ncols,
                inputStats->ByteSize,
                inputStats->Cost,
                inputStats->KeyColumns,
                inputStats->ColumnStatistics,
                inputStats->StorageType);
            outputStats->Labels = inputStats->Labels;
            return outputStats;
        }
    }
    return inputStats;
}

std::shared_ptr<TOptimizerStatistics> ApplyBytesHints(
    std::shared_ptr<TOptimizerStatistics>& inputStats,
    TVector<TString>& labels,
    TCardinalityHints hints
) {
    if (labels.size() != 1) {
        return inputStats;
    }

    for (auto h : hints.Hints) {
        if (h.JoinLabels.size() == 1 && h.JoinLabels == labels) {
            auto outputStats = std::make_shared<TOptimizerStatistics>(
                inputStats->Type,
                inputStats->Nrows,
                inputStats->Ncols,
                h.ApplyHint(inputStats->ByteSize),
                inputStats->Cost,
                inputStats->KeyColumns,
                inputStats->ColumnStatistics,
                inputStats->StorageType);
            outputStats->Labels = inputStats->Labels;
            return outputStats;
        }
    }
    return inputStats;
}

TCardinalityHints::TCardinalityHint* FindCardHint(TVector<TString>& labels, TCardinalityHints& hints) {
    THashSet<TString> labelsSet;
    labelsSet.insert(labels.begin(), labels.end());

    for (auto& h : hints.Hints) {
        THashSet<TString> hintLabels;
        hintLabels.insert(h.JoinLabels.begin(), h.JoinLabels.end());
        if (labelsSet == hintLabels) {
            return &h;
        }
    }

    return nullptr;
}

TCardinalityHints::TCardinalityHint* FindBytesHint(TVector<TString>& labels, TCardinalityHints& hints) {
    THashSet<TString> labelsSet;
    labelsSet.insert(labels.begin(), labels.end());

    for (auto& h : hints.Hints) {
        THashSet<TString> hintLabels;
        hintLabels.insert(h.JoinLabels.begin(), h.JoinLabels.end());
        if (labelsSet == hintLabels) {
            return &h;
        }
    }

    return nullptr;
}

} // namespace NKikimr::NKqp
