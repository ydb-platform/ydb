#include <ydb/apps/bridge_skipper/domain/health.h>
#include <ydb/apps/bridge_skipper/domain/mutation.h>
#include <ydb/apps/bridge_skipper/domain/policy.h>
#include <ydb/public/api/protos/ydb_monitoring.pb.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/unittest/registar.h>
#include <google/protobuf/text_format.h>
#include <util/stream/file.h>

namespace NBridgeSkipper {
namespace {

TClusterView View() {
    TClusterView view;
    view.Generation = 7;
    view.Piles = {{"a", EPileState::Primary}, {"b", EPileState::Synchronized}};
    view.SentAt = TMonotonic::Seconds(100);
    return view;
}

Ydb::Monitoring::SelfCheckResult Fixture(const TString& name) {
    TFileInput input(ArcadiaFromCurrentLocation(__SOURCE_FILE__, "fixtures/" + name + ".pbtxt"));
    Ydb::Monitoring::SelfCheckResult result;
    UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(input.ReadAll(), &result));
    return result;
}

TSelfCheckClassification Classify(const TString& name) {
    return ClassifySelfCheck(Fixture(name));
}

struct TScenario {
    TClusterView Cluster = View();
    THealthReplies Replies;
    THealthParams Params;
    THealthState State;
    TMonotonic Now = TMonotonic::Seconds(100);

    TScenario() {
        Params.BscWarmup = TDuration::Zero();
        AddSelfCheck("a", {});
    }

    void AddSelfCheck(const TString& pile, TSelfCheckClassification classification) {
        TEndpointState endpoint;
        endpoint.Endpoint = pile + ":2135";
        endpoint.Pile = pile;
        endpoint.Identity = EEndpointIdentity::Verified;
        endpoint.Current = true;
        Replies.Endpoints.push_back(endpoint);
        TSelfCheckReply reply;
        reply.Endpoint = endpoint.Endpoint;
        reply.ResponderPile = pile;
        reply.SentAt = Now;
        reply.Classification = std::move(classification);
        Replies.SelfChecks.push_back(std::move(reply));
    }

    void AddConnectivity(const TString& pile, bool aQuorum, bool bQuorum, bool bConfig = true) {
        TConnectivity report;
        report.VantagePile = pile;
        report.Generation = Cluster.Generation;
        report.SentAt = Now;
        report.Piles["a"] = {3, aQuorum ? 3u : 0u, aQuorum, true, true};
        report.Piles["b"] = {3, bQuorum ? 3u : 0u, bQuorum, bConfig, bConfig};
        Replies.Connectivity.push_back({pile + ":2135", report});
    }

    THealthEvaluation Evaluate() {
        return EvaluatePiles(Cluster, Replies, Now, Params, State);
    }

    void Refresh(ui64 seconds) {
        Now = TMonotonic::Seconds(seconds);
        for (auto& reply : Replies.SelfChecks) {
            reply.SentAt = Now;
        }
        for (auto& reply : Replies.Connectivity) {
            reply.Report.SentAt = Now;
        }
    }
};

void AssertVerdict(const THealthEvaluation& evaluation, const TString& pile, EPileVerdict expected) {
    UNIT_ASSERT(evaluation.Piles.contains(pile));
    UNIT_ASSERT(evaluation.Piles.at(pile).Verdict == expected);
    UNIT_ASSERT(!evaluation.Piles.at(pile).Reasons.empty());
}

} // namespace

Y_UNIT_TEST_SUITE(BridgeSkipperHealth) {
    Y_UNIT_TEST(FallbackEvidenceRedRequiresDecisiveVDiskReasons) {
        for (unsigned mode = 0; mode != 5; ++mode) {
            auto raw = Fixture("fallback_red");
            if (mode == 0) {
                raw.mutable_issue_log(2)->set_status(Ydb::Monitoring::StatusFlag::BLUE);
                raw.mutable_issue_log(2)->set_message("Replication in progress");
            } else if (mode == 1) {
                raw.mutable_issue_log(1)->set_reason(0, "missing");
            } else if (mode == 2) {
                raw.mutable_issue_log(2)->set_status(Ydb::Monitoring::StatusFlag::GREY);
            } else if (mode == 3) {
                raw.mutable_issue_log(1)->clear_reason();
            } else {
                raw.mutable_issue_log(1)->set_type("BRIDGE_GROUP");
            }
            UNIT_ASSERT_C(ClassifySelfCheck(raw).Parts.at("b") == EPart::Incomplete, mode);
        }
        UNIT_ASSERT(Classify("fallback_red").Parts.at("b") == EPart::FallbackRed);
    }

    Y_UNIT_TEST(FreshFallbackFailureTakesPrecedenceOverRetainedSettledLoss) {
        TScenario s;
        s.Replies.SelfChecks.clear();
        auto raw = Fixture("fallback_red");
        raw.mutable_issue_log(1)->mutable_location()->mutable_storage()->mutable_pool()->mutable_group()->mutable_pile()->set_name("a");
        s.AddSelfCheck("b", ClassifySelfCheck(raw));
        s.AddConnectivity("b", false, true);
        s.Now = TMonotonic::Seconds(101);
        s.AddConnectivity("b", false, true);
        s.Replies.Connectivity.back().Report.BindingInProgress = true;
        for (const ui64 now : {101u, 103u}) {
            s.Now = TMonotonic::Seconds(now);
            s.Replies.SelfChecks.back().SentAt = s.Now;
            s.Replies.Connectivity.back().Report.SentAt = s.Now;
            const auto evaluation = s.Evaluate();
            AssertVerdict(evaluation, "a", EPileVerdict::Failed);
            UNIT_ASSERT(evaluation.Piles.at("a").FailureEvidence == EFailureEvidence::Fallback);
            UNIT_ASSERT(evaluation.Piles.at("a").NewestEvidenceSentAt == s.Now);
        }
    }

    Y_UNIT_TEST(RealPrimaryPdiskErrorEstablishesStorageFailureDespiteOwnNodeQuorum) {
        const auto reply = Classify("real_fallback_primary_pdisk_error");
        UNIT_ASSERT(reply.Mode == ESelfCheckMode::Fallback);
        UNIT_ASSERT(reply.Parts.at("a") == EPart::FallbackRed);
        UNIT_ASSERT_VALUES_EQUAL(reply.StorageFailures.size(), 1);
        UNIT_ASSERT(reply.StorageFailures.contains("a"));
        TScenario s;
        s.Replies.SelfChecks.clear();
        s.AddSelfCheck("b", reply);
        s.AddConnectivity("a", true, true);
        s.AddConnectivity("b", true, true);
        const auto evaluation = s.Evaluate();
        UNIT_ASSERT(!evaluation.BscAvailable);
        AssertVerdict(evaluation, "a", EPileVerdict::Failed);
        UNIT_ASSERT(evaluation.Piles.at("a").FailureEvidence == EFailureEvidence::Storage);
        UNIT_ASSERT(evaluation.Piles.at("a").SelfQuorum);
        UNIT_ASSERT(evaluation.Piles.at("a").FallbackRed);
    }

    Y_UNIT_TEST(StorageFailureRequiresCompletePhysicalDiskErrorReasons) {
        for (unsigned invalid = 0; invalid != 19; ++invalid) {
            auto raw = Fixture("real_fallback_primary_pdisk_error");
            // These are the normalized recorded group, VDisk and PDisk. Keep
            // mutations tied to the recording's causal graph, not loose notes.
            UNIT_ASSERT_VALUES_EQUAL(raw.issue_log(4).id(), "issue5");
            UNIT_ASSERT_VALUES_EQUAL(raw.issue_log(5).id(), "issue6");
            UNIT_ASSERT_VALUES_EQUAL(raw.issue_log(8).id(), "issue9");
            switch (invalid) {
                case 0: // DeviceIoError exists, but is not a cause of the VDisk.
                    raw.mutable_issue_log(5)->clear_reason();
                    break;
                case 1:
                    raw.mutable_issue_log(5)->set_reason(0, "missing-pdisk");
                    break;
                case 2: {
                    auto duplicate = raw.issue_log(8);
                    *raw.add_issue_log() = duplicate;
                    break;
                }
                case 3: {
                    auto duplicate = raw.issue_log(4);
                    *raw.add_issue_log() = duplicate;
                    break;
                }
                case 4:
                    raw.mutable_issue_log(8)->set_type("STORAGE_NODE");
                    break;
                case 5:
                    raw.mutable_issue_log(8)->mutable_location()->mutable_storage()->mutable_pool()->mutable_group()->mutable_pile()->set_name("b");
                    break;
                case 6:
                    raw.mutable_issue_log(8)->mutable_location()->mutable_storage()->mutable_node()->set_id(2);
                    break;
                case 7:
                    raw.mutable_issue_log(8)->set_status(Ydb::Monitoring::StatusFlag::GREY);
                    break;
                case 8:
                    raw.mutable_issue_log(8)->set_message("PDisk is not available");
                    break;
                case 9:
                    raw.mutable_issue_log(8)->set_message("PDisk state is DeviceIoError ");
                    break;
                case 10:
                case 11: {
                    // One physical error cannot justify a group whose RED
                    // threshold also needs transport loss or replication.
                    auto other = raw.issue_log(5);
                    other.set_id("other-vdisk");
                    other.clear_reason();
                    other.set_message(invalid == 10 ? "VDisk is not available" : "Replication in progress");
                    if (invalid == 11) {
                        other.set_status(Ydb::Monitoring::StatusFlag::BLUE);
                    }
                    *raw.add_issue_log() = other;
                    raw.mutable_issue_log(4)->add_reason("other-vdisk");
                    break;
                }
                case 12: {
                    auto* truncated = raw.add_issue_log();
                    truncated->set_id("truncated");
                    truncated->set_type("HEALTHCHECK_STATUS");
                    truncated->set_status(Ydb::Monitoring::StatusFlag::RED);
                    break;
                }
                case 13:
                    raw.mutable_issue_log(4)->set_status(Ydb::Monitoring::StatusFlag::GREY);
                    break;
                case 14:
                    raw.mutable_issue_log(5)->mutable_location()->mutable_storage()->mutable_pool()->mutable_group()->clear_pile();
                    break;
                case 15:
                    raw.mutable_issue_log(5)->mutable_location()->mutable_storage()->mutable_pool()->mutable_group()->mutable_pile()->set_name("b");
                    break;
                case 16:
                    raw.mutable_issue_log(5)->set_type("PDISK");
                    break;
                case 17:
                    raw.mutable_issue_log(4)->clear_reason();
                    break;
                case 18:
                    raw.mutable_issue_log(4)->set_type("BRIDGE_GROUP");
                    break;
            }
            const auto classification = ClassifySelfCheck(raw);
            if (invalid == 12) {
                UNIT_ASSERT(classification.Truncated);
            } else {
                UNIT_ASSERT_C(classification.StorageFailures.empty(), invalid);
            }
            if (invalid == 10 || invalid == 11) {
                UNIT_ASSERT(classification.Parts.at("a") == EPart::FallbackRed);
            }
            TScenario s;
            s.Replies.SelfChecks.clear();
            s.AddSelfCheck("b", classification);
            s.AddConnectivity("a", true, true);
            s.AddConnectivity("b", true, true);
            const auto evaluation = s.Evaluate();
            UNIT_ASSERT_C(evaluation.Piles.at("a").Verdict == EPileVerdict::Unknown, invalid);
            UNIT_ASSERT_C(evaluation.Piles.at("a").SelfQuorum, invalid);
        }
    }

    Y_UNIT_TEST(StorageFailureNeedsEveryCurrentOutsideFallbackReplyToAgree) {
        for (const bool missing : {false, true}) {
            TScenario s;
            s.Cluster.Piles["c"] = EPileState::Synchronized;
            s.Replies.SelfChecks.clear();
            s.AddSelfCheck("b", Classify("real_fallback_primary_pdisk_error"));
            auto raw = Fixture("fallback_red");
            raw.mutable_issue_log(1)->mutable_location()->mutable_storage()->mutable_pool()->mutable_group()->mutable_pile()->set_name("a");
            if (missing) {
                raw.mutable_issue_log()->RemoveLast();
                raw.mutable_issue_log()->RemoveLast();
            }
            s.AddSelfCheck("c", ClassifySelfCheck(raw));
            s.AddConnectivity("a", true, true);
            s.AddConnectivity("b", true, true);
            AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        }
    }

    Y_UNIT_TEST(StorageFailureDoesNotOverrideCurrentBscEvidence) {
        TScenario s;
        s.AddSelfCheck("b", Classify("real_fallback_primary_pdisk_error"));
        s.AddConnectivity("a", true, true);
        s.AddConnectivity("b", true, true);
        const auto evaluation = s.Evaluate();
        UNIT_ASSERT(evaluation.BscAvailable);
        AssertVerdict(evaluation, "a", EPileVerdict::Healthy);
    }

    Y_UNIT_TEST(StorageFailureRequiresFreshCurrentAttributedEvidenceForTheBscHost) {
        for (unsigned invalid = 0; invalid != 7; ++invalid) {
            TScenario s;
            s.Replies.SelfChecks.clear();
            s.AddSelfCheck("b", Classify("real_fallback_primary_pdisk_error"));
            s.AddConnectivity("a", true, true);
            s.AddConnectivity("b", true, true);
            switch (invalid) {
                case 0: // Still within TTL, but before this generation was observed.
                    s.Replies.SelfChecks.back().SentAt = TMonotonic::Seconds(99);
                    break;
                case 1: {
                    // Observe this generation while the fallback reply is fresh.
                    const auto evaluation = s.Evaluate();
                    AssertVerdict(evaluation, "a", EPileVerdict::Failed);
                    UNIT_ASSERT(evaluation.Piles.at("a").FailureEvidence == EFailureEvidence::Storage);
                    s.Now = s.Now + s.Params.EvidenceTtl;
                    for (auto& reply : s.Replies.Connectivity) {
                        reply.Report.SentAt = s.Now;
                    }
                    break;
                }
                case 2:
                    s.Replies.Endpoints.back().Identity = EEndpointIdentity::Mismatch;
                    break;
                case 3:
                    s.Replies.Endpoints.back().Current = false;
                    break;
                case 4:
                    s.Replies.SelfChecks.back().ResponderPile.reset();
                    break;
                case 5:
                    s.Replies.SelfChecks.back().ResponderPile = "c";
                    break;
                case 6:
                    s.Cluster.Piles["a"] = EPileState::Synchronized;
                    s.Cluster.Piles["b"] = EPileState::Primary;
                    break;
            }
            UNIT_ASSERT_C(s.Evaluate().Piles.at("a").Verdict == EPileVerdict::Unknown, invalid);
        }
    }

    Y_UNIT_TEST(RecordedStorageFailureNeedsConfirmationAndAUsableSurvivor) {
        for (const bool damagedCandidate : {false, true}) {
            auto raw = Fixture("real_fallback_primary_pdisk_error");
            if (damagedCandidate) {
                // Keep the primary's physical-error proof, but give the
                // survivor its own explicit RED group part in the same reply.
                const auto candidateFailure = Fixture("fallback_red");
                for (const auto& issue : candidateFailure.issue_log()) {
                    *raw.add_issue_log() = issue;
                }
            }
            TScenario s;
            s.Replies.SelfChecks.clear();
            s.AddSelfCheck("b", ClassifySelfCheck(raw));
            s.AddConnectivity("a", true, true);
            s.AddConnectivity("b", true, true);
            for (auto& reply : s.Replies.Connectivity) {
                reply.Report.BindingInProgress = true;
            }
            TConfirmations confirmations;
            for (const ui64 now : {100u, 101u, 102u}) {
                s.Refresh(now);
                const auto health = s.Evaluate();
                AssertVerdict(health, "a", EPileVerdict::Failed);
                UNIT_ASSERT(health.Piles.at("a").SelfQuorum);
                UNIT_ASSERT(health.Piles.at("a").FailureEvidence == EFailureEvidence::Storage);
                confirmations.Update(s.Cluster, health.Piles, s.Now);
                TViewSelection selection;
                selection.View = s.Cluster;
                const auto decision = Decide(selection, health, confirmations, {}, s.Replies.Endpoints,
                    TDuration::Seconds(2));
                if (now < 102) {
                    UNIT_ASSERT(decision.Kind == EDecisionKind::Confirming);
                    UNIT_ASSERT(!decision.Plan);
                } else if (damagedCandidate) {
                    UNIT_ASSERT(decision.Blocker == EBlockerReason::NoCandidate);
                    UNIT_ASSERT(!decision.Plan);
                } else {
                    UNIT_ASSERT(decision.Kind == EDecisionKind::Ready);
                    UNIT_ASSERT(decision.Plan);
                    UNIT_ASSERT_VALUES_EQUAL(decision.Plan->ExpectedGeneration, s.Cluster.Generation);
                    UNIT_ASSERT_VALUES_EQUAL(decision.Plan->Endpoint, "b:2135");
                    const TExactUpdate expected = {{"a", EPileState::Disconnected}, {"b", EPileState::Primary}};
                    UNIT_ASSERT(decision.Plan->Update == expected);
                }
            }
        }
    }

    Y_UNIT_TEST(StorageFailureHonorsRoleWarmupAndEvidenceGaps) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(20);
        s.Replies.SelfChecks.clear();
        s.AddSelfCheck("b", Classify("real_fallback_primary_pdisk_error"));
        s.AddConnectivity("a", true, true);
        s.AddConnectivity("b", true, true);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Failed);
        // Changing PRIMARY/PROMOTED keeps a as BSC host but starts a new
        // epoch: even a complete device-error reply must respect the warm-up.
        s.Cluster.Piles["a"] = EPileState::Promoted;
        s.Cluster.Piles["b"] = EPileState::Primary;
        ++s.Cluster.Generation;
        for (auto& reply : s.Replies.Connectivity) {
            reply.Report.Generation = s.Cluster.Generation;
        }
        s.Refresh(101);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        s.Refresh(120);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        TConfirmations confirmations;
        for (const ui64 now : {121u, 123u}) {
            s.Refresh(now);
            const auto health = s.Evaluate();
            AssertVerdict(health, "a", EPileVerdict::Failed);
            confirmations.Update(s.Cluster, health.Piles, s.Now);
        }
        UNIT_ASSERT(confirmations.IsConfirmed("a", TDuration::Seconds(2)));
        s.Now = TMonotonic::Seconds(153); // the newest send is exactly one TTL old
        auto health = s.Evaluate();
        AssertVerdict(health, "a", EPileVerdict::Unknown);
        confirmations.Update(s.Cluster, health.Piles, s.Now);
        UNIT_ASSERT(!confirmations.IsConfirmed("a", TDuration::Seconds(2)));
        s.Refresh(154);
        health = s.Evaluate();
        AssertVerdict(health, "a", EPileVerdict::Failed);
        confirmations.Update(s.Cluster, health.Piles, s.Now);
        UNIT_ASSERT(!confirmations.IsConfirmed("a", TDuration::Seconds(2)));
        s.Refresh(156);
        health = s.Evaluate();
        confirmations.Update(s.Cluster, health.Piles, s.Now);
        UNIT_ASSERT(confirmations.IsConfirmed("a", TDuration::Seconds(2)));
    }

    Y_UNIT_TEST(ValidatedConnectivityKeepsQueriedEndpointForRouting) {
        for (const unsigned invalid : {0u, 1u, 2u, 3u}) {
            TScenario s;
            s.Replies.Endpoints.front().Endpoint = "a1";
            s.Replies.SelfChecks.front().Endpoint = "a1";
            s.AddSelfCheck("a", {});
            s.Replies.Endpoints.back().Endpoint = "a2";
            s.Replies.SelfChecks.back().Endpoint = "a2";
            s.AddConnectivity("a", false, true);
            s.Replies.Connectivity.back().Endpoint = "a1";
            s.AddConnectivity("a", true, true);
            s.Replies.Connectivity.back().Endpoint = "a2";
            // A forwarded reporter id is not the queried receiving endpoint.
            s.Replies.Connectivity.back().Report.ReporterNodeId = 999;
            if (invalid == 1) {
                s.Replies.Connectivity.back().Report.SentAt = TMonotonic::Seconds(69);
            } else if (invalid == 2) {
                s.Replies.Endpoints.back().Identity = EEndpointIdentity::Mismatch;
            } else if (invalid == 3) {
                --s.Replies.Connectivity.back().Report.Generation;
            }
            const auto health = s.Evaluate();
            const auto endpoint = SelectMutationEndpoint(s.Cluster, s.Replies.Endpoints,
                {{"b", EPileState::Disconnected}}, health.Connectivity);
            if (invalid) {
                UNIT_ASSERT(!endpoint);
            } else {
                UNIT_ASSERT(endpoint);
                UNIT_ASSERT_VALUES_EQUAL(*endpoint, "a2");
            }
        }
    }

    Y_UNIT_TEST(FallbackGreyIsUnknownAndDecisiveNonHostRedFails) {
        for (const TString name : {"fallback_grey", "fallback_red"}) {
            TScenario s;
            s.Replies.SelfChecks.front().Classification = Classify(name);
            const auto evaluation = s.Evaluate();
            UNIT_ASSERT(!evaluation.BscAvailable);
            AssertVerdict(evaluation, "a", EPileVerdict::Unknown);
            AssertVerdict(evaluation, "b", name == "fallback_red" ? EPileVerdict::Failed : EPileVerdict::Unknown);
            if (name == "fallback_red") {
                UNIT_ASSERT(evaluation.Piles.at("b").FailureEvidence == EFailureEvidence::Fallback);
            }
            UNIT_ASSERT(evaluation.Piles.at("b").FallbackRed);
            UNIT_ASSERT(!evaluation.Piles.at("a").FallbackRed);
        }
    }

    Y_UNIT_TEST(NonHostFallbackNeedsCurrentCompleteAttributedEvidence) {
        for (unsigned invalid = 0; invalid != 14; ++invalid) {
            auto raw = Fixture("fallback_red");
            switch (invalid) {
                case 0:
                    raw.mutable_issue_log(1)->set_status(Ydb::Monitoring::StatusFlag::GREY);
                    break;
                case 1:
                    raw.mutable_issue_log(2)->set_status(Ydb::Monitoring::StatusFlag::GREY);
                    break;
                case 2:
                    raw.mutable_issue_log(1)->set_reason(0, "missing");
                    break;
                case 3: {
                    const auto duplicate = raw.issue_log(2);
                    *raw.add_issue_log() = duplicate; // Ambiguous VDisk reason ID.
                    break;
                }
                case 4:
                    raw.mutable_issue_log(1)->clear_reason();
                    break;
                case 5:
                    raw.mutable_issue_log(2)->set_status(Ydb::Monitoring::StatusFlag::BLUE);
                    raw.mutable_issue_log(2)->set_message("Replication in progress");
                    break;
                case 6: {
                    auto* truncation = raw.add_issue_log();
                    truncation->set_id("truncated");
                    truncation->set_type("HEALTHCHECK_STATUS");
                    truncation->set_status(Ydb::Monitoring::StatusFlag::RED);
                    break;
                }
                case 7:
                    raw.mutable_issue_log(1)->mutable_location()->mutable_storage()->mutable_pool()->mutable_group()->clear_pile();
                    break;
            }
            TScenario s;
            s.Replies.SelfChecks.front().Classification = ClassifySelfCheck(raw);
            switch (invalid) {
                case 8: s.Replies.SelfChecks.front().ResponderPile = "c"; break;
                case 9: s.Replies.SelfChecks.front().ResponderPile.reset(); break;
                case 10: s.Replies.Endpoints.front().Current = false; break;
                case 11: s.Replies.Endpoints.front().Identity = EEndpointIdentity::Mismatch; break;
                case 12: {
                    // Expire a reply that was sent in the observed generation.
                    const auto evaluation = s.Evaluate();
                    AssertVerdict(evaluation, "b", EPileVerdict::Failed);
                    UNIT_ASSERT(evaluation.Piles.at("b").FailureEvidence == EFailureEvidence::Fallback);
                    s.Now = s.Now + s.Params.EvidenceTtl;
                    break;
                }
                case 13: s.Replies.SelfChecks.front().SentAt = TMonotonic::Seconds(99); break;
            }
            UNIT_ASSERT_C(s.Evaluate().Piles.at("b").Verdict == EPileVerdict::Unknown, invalid);
        }
    }

    Y_UNIT_TEST(NonHostOwnQuorumVetoIncludesPhysicalDiskErrorsAndBindingReports) {
        for (const TString fixture : {"fallback_red", "real_fallback_primary_pdisk_error"}) {
            auto raw = Fixture(fixture);
            if (fixture == "fallback_red") {
                raw.mutable_issue_log(1)->mutable_location()->mutable_storage()->mutable_pool()->mutable_group()->mutable_pile()->set_name("a");
            }
            for (const bool binding : {false, true}) {
                TScenario s;
                s.Cluster.Piles = {{"a", EPileState::Synchronized}, {"b", EPileState::Primary}};
                s.Replies.SelfChecks.clear();
                s.Replies.Endpoints.clear();
                s.AddSelfCheck("b", ClassifySelfCheck(raw));
                TSelfCheckClassification own;
                own.Mode = ESelfCheckMode::Fallback;
                s.AddSelfCheck("a", own);
                s.AddConnectivity("a", true, true);
                s.AddConnectivity("b", true, true);
                for (auto& reply : s.Replies.Connectivity) {
                    reply.Report.BindingInProgress = binding;
                }
                const auto evaluation = s.Evaluate();
                UNIT_ASSERT(!evaluation.BscAvailable);
                AssertVerdict(evaluation, "a", EPileVerdict::Unknown);
                UNIT_ASSERT(evaluation.Piles.at("a").SelfQuorum);
            }
        }
    }

    Y_UNIT_TEST(NonHostFallbackRequiresKnownParticipationAndRespectsLifecycle) {
        struct TCase {
            EPileState State;
            std::optional<bool> InConfigQuorum;
            bool Binding;
            bool Participating;
            std::optional<EPileVerdict> Verdict;
        };
        const TCase cases[] = {
            {EPileState::Synchronized, {}, true, true, EPileVerdict::Failed},
            {EPileState::NotSynchronized, true, true, true, EPileVerdict::Failed},
            {EPileState::NotSynchronized, false, true, true, EPileVerdict::Unknown},
            {EPileState::NotSynchronized, {}, true, true, EPileVerdict::Unknown},
            {EPileState::NotSynchronized, false, false, false, {}},
            {EPileState::Suspended, true, true, false, EPileVerdict::Unknown},
            {EPileState::Disconnected, true, true, false, {}},
            {EPileState::Inactive, true, true, false, {}},
            {EPileState::HotStandby, true, true, false, {}},
        };
        for (const auto& test : cases) {
            TScenario s;
            s.Cluster.Piles["b"] = test.State;
            s.Replies.SelfChecks.front().Classification = Classify("fallback_red");
            if (test.InConfigQuorum) {
                s.AddConnectivity("a", true, false, *test.InConfigQuorum);
                s.Replies.Connectivity.front().Report.BindingInProgress = test.Binding;
            }
            const auto evaluation = s.Evaluate();
            UNIT_ASSERT_VALUES_EQUAL(evaluation.Participating.contains("b"), test.Participating);
            UNIT_ASSERT_VALUES_EQUAL(evaluation.Piles.contains("b"), test.Verdict.has_value());
            if (test.Verdict) {
                AssertVerdict(evaluation, "b", *test.Verdict);
            }
        }
    }

    Y_UNIT_TEST(RedPartAndInheritedParentAreOnePilePart) {
        auto raw = Fixture("bsc_red");
        auto classification = ClassifySelfCheck(raw);
        UNIT_ASSERT_VALUES_EQUAL(classification.Parts.size(), 1);
        UNIT_ASSERT(classification.Parts.at("b") == EPart::RedPart);
        raw.mutable_issue_log(1)->set_status(Ydb::Monitoring::StatusFlag::RED);
        classification = ClassifySelfCheck(raw);
        UNIT_ASSERT_VALUES_EQUAL(classification.Parts.size(), 1);
        TScenario s;
        s.Replies.SelfChecks.front().Classification = classification;
        auto evaluation = s.Evaluate();
        AssertVerdict(evaluation, "b", EPileVerdict::Failed);
        AssertVerdict(evaluation, "a", EPileVerdict::Healthy);
        UNIT_ASSERT_VALUES_EQUAL(evaluation.Piles.at("b").NewestEvidenceSentAt, s.Now);
    }

    // D4: a GREY "no data" group with a pile name is an unknown part; without one it is nothing.
    Y_UNIT_TEST(GreyNoDataGroupIsAnIncompletePartOnlyWithAPileName) {
        auto raw = Fixture("fallback_grey");
        auto classification = ClassifySelfCheck(raw);
        UNIT_ASSERT_VALUES_EQUAL(classification.Parts.size(), 1);
        UNIT_ASSERT(classification.Parts.at("b") == EPart::Incomplete);
        UNIT_ASSERT_VALUES_EQUAL(classification.UnnamedRed, 0);
        raw.mutable_issue_log(1)->clear_location();
        classification = ClassifySelfCheck(raw);
        UNIT_ASSERT(classification.Parts.empty());
        UNIT_ASSERT_VALUES_EQUAL(classification.UnnamedRed, 0);
    }

    Y_UNIT_TEST(UnattributedAndObservationIssuesDoNotBlamePiles) {
        auto raw = Fixture("unattributed");
        for (const TString type : {"PILE_STATE_STORAGE", "PILE_SCHEME_BOARD", "PILE_BOARD", "BRIDGE_PILE"}) {
            auto* issue = raw.add_issue_log();
            issue->set_type(type);
            issue->set_status(Ydb::Monitoring::StatusFlag::RED);
            issue->mutable_location()->mutable_compute()->mutable_pile()->set_name("b");
        }
        const auto classification = ClassifySelfCheck(raw);
        UNIT_ASSERT_VALUES_EQUAL(classification.UnnamedRed, 1);
        UNIT_ASSERT_VALUES_EQUAL(classification.Parts.size(), 1);
        UNIT_ASSERT(classification.Parts.at("17") == EPart::RedPart);
        UNIT_ASSERT_VALUES_EQUAL(classification.Notes.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(classification.Notes.back(), "BRIDGE_PILE RED pile=b: ");
        UNIT_ASSERT_VALUES_EQUAL(classification.SelfCheckResult, "EMERGENCY");
        TScenario s;
        s.Replies.SelfChecks.front().Classification = classification;
        const auto evaluation = s.Evaluate();
        AssertVerdict(evaluation, "b", EPileVerdict::Healthy);
    }

    Y_UNIT_TEST(CleanBscReplyWithPileIssuesIsCleanAndNoted) {
        const auto classification = Classify("bsc_clean_with_pile_issues");
        UNIT_ASSERT(classification.Mode == ESelfCheckMode::Bsc);
        UNIT_ASSERT(classification.Parts.empty());
        UNIT_ASSERT_VALUES_EQUAL(classification.Notes.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(classification.Notes.front(),
            "PILE_STATE_STORAGE RED pile=b: There is not enough functional rings");
        UNIT_ASSERT_VALUES_EQUAL(classification.OmittedNotes, 0);
        TScenario s;
        s.Replies.SelfChecks.front().Classification = classification;
        const auto evaluation = s.Evaluate();
        AssertVerdict(evaluation, "a", EPileVerdict::Healthy);
        AssertVerdict(evaluation, "b", EPileVerdict::Healthy);
    }

    Y_UNIT_TEST(NotesAreBoundedAndCounted) {
        auto raw = Fixture("bsc_clean_with_pile_issues");
        for (size_t i = 0; i < MaxSelfCheckNotes + 3; ++i) {
            *raw.add_issue_log() = raw.issue_log(0);
        }
        const auto classification = ClassifySelfCheck(raw);
        UNIT_ASSERT_VALUES_EQUAL(classification.Notes.size(), MaxSelfCheckNotes);
        UNIT_ASSERT_VALUES_EQUAL(classification.OmittedNotes, 4);
    }

    Y_UNIT_TEST(ReplicationRequiresOnlyExactBlueVDiskReasons) {
        auto raw = Fixture("blue_only");
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::ReplicatingPart);
        TScenario s;
        s.Replies.SelfChecks.front().Classification = ClassifySelfCheck(raw);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Replicating);
        raw.mutable_issue_log(3)->set_status(Ydb::Monitoring::StatusFlag::RED);
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::RedPart);
        s.Replies.SelfChecks.front().Classification = ClassifySelfCheck(raw);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Failed);
        raw.mutable_issue_log(3)->set_status(Ydb::Monitoring::StatusFlag::BLUE);
        raw.mutable_issue_log(3)->set_message("Replication in progress ");
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::RedPart);
        raw.mutable_issue_log(3)->set_message("Replication in progress");
        raw.mutable_issue_log(1)->add_reason("missing");
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::Incomplete);
        s.Replies.SelfChecks.front().Classification = ClassifySelfCheck(raw);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
    }

    Y_UNIT_TEST(ThrottledReasonIsNeutralForReplication) {
        auto raw = Fixture("blue_with_orange");
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::ReplicatingPart);
        TScenario s;
        s.Replies.SelfChecks.front().Classification = ClassifySelfCheck(raw);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Replicating);
        raw.mutable_issue_log(5)->set_status(Ydb::Monitoring::StatusFlag::YELLOW);
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::ReplicatingPart);
        // At least one replication reason is still required.
        for (int i = 2; i < 5; ++i) {
            raw.mutable_issue_log(i)->set_status(Ydb::Monitoring::StatusFlag::GREEN);
        }
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::RedPart);
        raw = Fixture("blue_with_orange");
        for (const auto status : {Ydb::Monitoring::StatusFlag::RED, Ydb::Monitoring::StatusFlag::GREY}) {
            raw.mutable_issue_log(5)->set_status(status);
            UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::RedPart);
        }
    }

    Y_UNIT_TEST(PartPrecedencePreservesAnyRedGroup) {
        auto raw = Fixture("blue_only");
        *raw.add_issue_log() = Fixture("bsc_red").issue_log(2);
        raw.mutable_issue_log(raw.issue_log_size() - 1)->set_id("other");
        raw.mutable_issue_log(raw.issue_log_size() - 1)->clear_reason();
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::RedPart);
        raw = Fixture("fallback_grey");
        *raw.add_issue_log() = Fixture("fallback_red").issue_log(1);
        raw.mutable_issue_log(raw.issue_log_size() - 1)->set_reason(0, "red-disk");
        *raw.add_issue_log() = Fixture("fallback_red").issue_log(2);
        raw.mutable_issue_log(raw.issue_log_size() - 1)->set_id("red-disk");
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::FallbackRed);
        raw = Fixture("blue_only");
        *raw.add_issue_log() = Fixture("blue_only").issue_log(1);
        raw.mutable_issue_log(raw.issue_log_size() - 1)->set_id("other");
        raw.mutable_issue_log(raw.issue_log_size() - 1)->add_reason("missing");
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::Incomplete);
        *raw.add_issue_log() = Fixture("bsc_red").issue_log(2);
        raw.mutable_issue_log(raw.issue_log_size() - 1)->set_id("red");
        raw.mutable_issue_log(raw.issue_log_size() - 1)->clear_reason();
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::RedPart);
    }

    Y_UNIT_TEST(TruncationPreservesReplicationWhenAnotherPileLosesReasons) {
        auto raw = Fixture("blue_only");
        const auto truncated = Fixture("truncated");
        // Keep both BLUE reasons for b, but omit the VDisk referenced by group 2 in c.
        *raw.add_issue_log() = truncated.issue_log(2);
        *raw.add_issue_log() = truncated.issue_log(3);
        *raw.add_issue_log() = truncated.issue_log(5);

        TScenario s;
        s.Cluster.Piles["c"] = EPileState::Synchronized;
        auto& classification = s.Replies.SelfChecks.front().Classification;
        classification = ClassifySelfCheck(raw);
        UNIT_ASSERT(classification.Truncated);
        UNIT_ASSERT(classification.Parts.at("b") == EPart::ReplicatingPart);
        UNIT_ASSERT(classification.Parts.at("c") == EPart::Incomplete);
        const auto evaluation = s.Evaluate();
        AssertVerdict(evaluation, "a", EPileVerdict::Unknown);
        AssertVerdict(evaluation, "b", EPileVerdict::Replicating);
        AssertVerdict(evaluation, "c", EPileVerdict::Unknown);
    }

    Y_UNIT_TEST(TruncationBlocksHealthButNotFailureAndYellowOnlyWarns) {
        auto raw = Fixture("truncated");
        TScenario s;
        s.Cluster.Piles["c"] = EPileState::Synchronized;
        s.Replies.SelfChecks.front().Classification = ClassifySelfCheck(raw);
        UNIT_ASSERT(s.Replies.SelfChecks.front().Classification.Truncated);
        UNIT_ASSERT(s.Replies.SelfChecks.front().Classification.Parts.at("b") == EPart::Incomplete);
        UNIT_ASSERT(s.Replies.SelfChecks.front().Classification.Parts.at("c") == EPart::RedPart);
        auto evaluation = s.Evaluate();
        AssertVerdict(evaluation, "a", EPileVerdict::Unknown);
        AssertVerdict(evaluation, "b", EPileVerdict::Unknown);
        AssertVerdict(evaluation, "c", EPileVerdict::Failed);
        for (const auto status : {Ydb::Monitoring::StatusFlag::YELLOW, Ydb::Monitoring::StatusFlag::ORANGE}) {
            raw.mutable_issue_log(raw.issue_log_size() - 1)->set_status(status);
            auto classification = ClassifySelfCheck(raw);
            UNIT_ASSERT(!classification.Truncated);
            UNIT_ASSERT(classification.SizeWarning);
            s.Replies.SelfChecks.front().Classification = classification;
            AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
        }
    }

    Y_UNIT_TEST(DuplicateReasonIdIsIncompleteNotRed) {
        auto raw = Fixture("bsc_red");
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::RedPart);
        // A second issue with the VDisk's id makes the reason ambiguous.
        auto* twin = raw.add_issue_log();
        twin->set_id("disk");
        twin->set_type("VDISK");
        twin->set_status(Ydb::Monitoring::StatusFlag::GREEN);
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.at("b") == EPart::Incomplete);
        TScenario s;
        s.Replies.SelfChecks.front().Classification = ClassifySelfCheck(raw);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
    }

    Y_UNIT_TEST(FallbackMarkerIsExact) {
        auto raw = Fixture("fallback_grey");
        UNIT_ASSERT(ClassifySelfCheck(raw).Mode == ESelfCheckMode::Fallback);
        UNIT_ASSERT(ClassifySelfCheck(raw).Notes.empty());
        for (const TString text : {"System tablet BSC didn't provide information ", "System tablet BSC didn't provide storage configuration"}) {
            raw.mutable_issue_log(0)->set_message(text);
            UNIT_ASSERT(ClassifySelfCheck(raw).Mode == ESelfCheckMode::Bsc);
        }
        raw = Fixture("fallback_grey");
        raw.mutable_issue_log(0)->set_status(Ydb::Monitoring::StatusFlag::ORANGE);
        UNIT_ASSERT(ClassifySelfCheck(raw).Mode == ESelfCheckMode::Bsc);
        raw = Fixture("fallback_grey");
        raw.mutable_issue_log(0)->set_type("STORAGE_GROUP");
        UNIT_ASSERT(ClassifySelfCheck(raw).Mode == ESelfCheckMode::Bsc);
    }

    Y_UNIT_TEST(Stage2ParticipatesAndStage1DoesNot) {
        TScenario s;
        s.Cluster.Piles["b"] = EPileState::NotSynchronized;
        s.Replies.SelfChecks.front().Classification = Classify("stage2");
        s.AddConnectivity("a", true, false);
        auto evaluation = s.Evaluate();
        UNIT_ASSERT(evaluation.Participating.contains("b"));
        AssertVerdict(evaluation, "b", EPileVerdict::Failed);
        UNIT_ASSERT(evaluation.Participation.contains("b"));
        UNIT_ASSERT(evaluation.Participation.at("b").Value == std::optional<bool>(true));
        s.Replies.SelfChecks.front().Classification = Classify("fallback_grey");
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Lost);
        s.Replies.Connectivity.front().Report.Piles["b"].InConfigQuorum = false;
        s.Replies.Connectivity.front().Report.Piles["b"].InDataQuorum = false;
        UNIT_ASSERT(!s.Evaluate().Piles.contains("b"));
        UNIT_ASSERT(!s.Evaluate().Participating.contains("b"));
        for (const auto state : {EPileState::Disconnected, EPileState::Inactive}) {
            s.Cluster.Piles["b"] = state;
            UNIT_ASSERT(!s.Evaluate().Piles.contains("b"));
        }
    }

    Y_UNIT_TEST(BindingReportEstablishesStage2Participation) {
        TScenario s;
        s.Cluster.Piles["b"] = EPileState::NotSynchronized;
        // The default clean BSC reply has no part for b.
        auto evaluation = s.Evaluate();
        UNIT_ASSERT(evaluation.Participation.contains("b"));
        UNIT_ASSERT(!evaluation.Participation.at("b").Value.has_value());

        s.AddConnectivity("a", true, false);
        s.Replies.Connectivity.front().Report.BindingInProgress = true;
        evaluation = s.Evaluate();
        UNIT_ASSERT(evaluation.Participation.contains("b"));
        UNIT_ASSERT(evaluation.Participation.at("b").Value == std::optional<bool>(true));
    }

    Y_UNIT_TEST(BindingNegativeDoesNotProveStageOne) {
        TScenario s;
        s.Cluster.Piles["b"] = EPileState::NotSynchronized;
        s.Replies.SelfChecks.front().Classification = Classify("fallback_grey");
        s.AddConnectivity("a", true, false, false);
        auto& report = s.Replies.Connectivity.front().Report;
        report.BindingInProgress = true;
        auto evaluation = s.Evaluate();
        UNIT_ASSERT(!evaluation.Participation.at("b").Value.has_value());
        UNIT_ASSERT(evaluation.Participating.contains("b"));
        AssertVerdict(evaluation, "b", EPileVerdict::Unknown);
        report.BindingInProgress = false;
        evaluation = s.Evaluate();
        UNIT_ASSERT(evaluation.Participation.at("b").Value == std::optional<bool>(false));
        UNIT_ASSERT_VALUES_EQUAL(evaluation.Participation.at("b").SentAt, s.Now);
        UNIT_ASSERT(!evaluation.Participating.contains("b"));
    }

    Y_UNIT_TEST(LostNeedsUnanimousOutsideReportsAndNoInsideQuorum) {
        TScenario s;
        s.Replies.SelfChecks.front().Classification = Classify("fallback_grey");
        s.AddConnectivity("a", true, false);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Lost);
        s.AddSelfCheck("b", Classify("fallback_grey"));
        s.AddConnectivity("b", false, true);
        const auto partition = s.Evaluate();
        AssertVerdict(partition, "a", EPileVerdict::Unknown);
        AssertVerdict(partition, "b", EPileVerdict::Unknown);
        UNIT_ASSERT(partition.Piles.at("b").SelfQuorum);
        // Reporter node/root do not redefine the configured endpoint's vantage.
        s.Replies.Connectivity.back().Report.ReporterNodeId = 12345;
        s.Replies.Connectivity.back().Report.ReporterIsRoot = true;
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        s.Replies.Connectivity.pop_back();
        s.Replies.Connectivity.front().Report.Piles.erase("b");
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
    }

    Y_UNIT_TEST(OutsideReportsMustAgreeOnConfigQuorumWithoutNodeQuorum) {
        TScenario s;
        s.Replies.SelfChecks.front().Classification = Classify("fallback_grey");
        s.Cluster.Piles["c"] = EPileState::Synchronized;
        s.AddSelfCheck("c", Classify("fallback_grey"));
        s.AddConnectivity("a", true, false);
        s.AddConnectivity("c", true, true);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        auto& b = s.Replies.Connectivity.back().Report.Piles["b"];
        b.HasNodeQuorum = false;
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Lost);
        b.InConfigQuorum = false;
        b.InDataQuorum = false;
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
    }

    Y_UNIT_TEST(SuspendedOnlyHasLostRule) {
        TScenario s;
        s.Cluster.Piles["b"] = EPileState::Suspended;
        s.Replies.SelfChecks.front().Classification = Classify("bsc_red");
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        s.AddConnectivity("a", true, false);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Lost);
        UNIT_ASSERT(!s.Evaluate().Participating.contains("b"));
        s.Replies.Connectivity.front().Report.Piles["b"].HasNodeQuorum = true;
        s.Replies.SelfChecks.front().Classification = {};
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
    }

    Y_UNIT_TEST(SelfCheckValidityUsesSendTimeAndLatestResponderState) {
        for (ui32 gate = 0; gate < 5; ++gate) {
            TScenario s;
            auto& endpoint = s.Replies.Endpoints.front();
            auto& reply = s.Replies.SelfChecks.front();
            reply.Classification = Classify("bsc_red");
            switch (gate) {
                case 0: endpoint.Current = false; break;
                case 1: reply.SentAt = TMonotonic::Seconds(79); s.Now = TMonotonic::Seconds(110); break;
                case 2: endpoint.Identity = EEndpointIdentity::Mismatch; break;
                case 3: endpoint.Identity = EEndpointIdentity::Unknown; break;
                // A VERIFIED endpoint whose storage config is not ready.
                case 4: reply.ResponderPile.reset(); break;
            }
            const auto evaluation = s.Evaluate();
            UNIT_ASSERT(!evaluation.BscAvailable);
            AssertVerdict(evaluation, "b", EPileVerdict::Unknown);
        }
        TScenario boundary;
        boundary.Replies.SelfChecks.front().SentAt = boundary.Now - boundary.Params.EvidenceTtl;
        UNIT_ASSERT(!boundary.Evaluate().BscAvailable);
    }

    Y_UNIT_TEST(ConnectivityValidityExcludesUnverifiedAndStale) {
        for (ui32 gate = 0; gate < 5; ++gate) {
            TScenario s;
            s.AddConnectivity("a", true, false);
            auto& report = s.Replies.Connectivity.front().Report;
            switch (gate) {
                case 0: report.Generation = 6; break;
                case 1: report.SentAt = TMonotonic::Seconds(69); break;
                case 2: report.SentAt = TMonotonic::Seconds(79); s.Now = TMonotonic::Seconds(110); break;
                case 3: s.Replies.Endpoints.front().Current = false; break;
                case 4: s.Replies.Endpoints.front().Identity = EEndpointIdentity::Mismatch; break;
            }
            UNIT_ASSERT(s.Evaluate().Connectivity.empty());
        }
    }

    Y_UNIT_TEST(EmptyPileNameNeedsExplicitIdentityAndLocationPresence) {
        auto raw = Fixture("bsc_red");
        raw.mutable_issue_log(2)->mutable_location()->mutable_storage()->mutable_pool()->mutable_group()->mutable_pile()->set_name("");
        const TNamedPileStates piles = {{"", EPileState::Primary}};
        UNIT_ASSERT(ClassifySelfCheck(raw).Parts.contains(""));
        raw.mutable_issue_log(2)->mutable_location()->mutable_storage()->mutable_pool()->mutable_group()->clear_pile();
        UNIT_ASSERT(!ClassifySelfCheck(raw).Parts.contains(""));
        UNIT_ASSERT_VALUES_EQUAL(ClassifySelfCheck(raw).UnnamedRed, 1);
        TScenario s;
        s.Cluster.Piles = piles;
        s.Replies = {};
        s.AddSelfCheck("", {});
        AssertVerdict(s.Evaluate(), "", EPileVerdict::Healthy);
        s.Replies.SelfChecks.front().ResponderPile.reset();
        AssertVerdict(s.Evaluate(), "", EPileVerdict::Unknown);
    }

    Y_UNIT_TEST(MixedBscRepliesAreUnknownAndReplicatingNeedsNoCleanReply) {
        TScenario s;
        s.Replies.SelfChecks.front().Classification = Classify("bsc_red");
        s.AddSelfCheck("b", {});
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        s.Replies.SelfChecks.back().Classification = Classify("blue_only");
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Replicating);
        s.Replies.SelfChecks.back().Classification = Classify("fallback_grey");
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Failed);
    }

    Y_UNIT_TEST(WarmupRequiresContinuousCleanAndResetsOnRolesOrFallback) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        s.Refresh(129);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        s.Refresh(130);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
        s.Cluster.Piles["b"] = EPileState::Promoted;
        s.Refresh(131);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        s.Refresh(161);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
        s.Cluster.Piles["a"] = EPileState::Synchronized;
        s.Cluster.Piles["b"] = EPileState::Primary;
        s.Refresh(162);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        s.Refresh(192);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
        s.Replies.SelfChecks.front().Classification = Classify("fallback_grey");
        s.Refresh(193);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        UNIT_ASSERT(s.State.CleanSince.empty());
        s.Replies.SelfChecks.front().Classification = {};
        s.Refresh(194);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
    }

    Y_UNIT_TEST(RoleChangeWarmupExcludesCachedPreChangeSends) {
        for (const bool promotion : {false, true}) {
            TScenario s;
            s.Params.BscWarmup = TDuration::Seconds(30);
            AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
            s.Now = TMonotonic::Seconds(129);
            ++s.Cluster.Generation;
            if (promotion) {
                s.Cluster.Piles["b"] = EPileState::Promoted;
            } else {
                s.Cluster.Piles["a"] = EPileState::Synchronized;
                s.Cluster.Piles["b"] = EPileState::Primary;
            }
            // The latest successful health call was sent at 100. Fresh state
            // reads alone cannot make it support the new BSC's warm-up.
            AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
            UNIT_ASSERT(s.State.CleanSince.empty());
            s.Refresh(130);
            AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
            UNIT_ASSERT_VALUES_EQUAL(s.State.CleanSince.at("b").Since, TMonotonic::Seconds(130));
            s.Refresh(159);
            AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
            s.Refresh(160);
            AssertVerdict(s.Evaluate(), "b", EPileVerdict::Healthy);
        }
    }

    Y_UNIT_TEST(WarmupMeasuresSendTimesAndRestartsAfterATtlGap) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        // The reply sent at 100 arrives late; the window starts at its send time.
        s.Now = TMonotonic::Seconds(112);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        UNIT_ASSERT_VALUES_EQUAL(s.State.CleanSince.at("a").Since, TMonotonic::Seconds(100));
        // No fresh reply at all keeps the window.
        s.Now = TMonotonic::Seconds(131);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        UNIT_ASSERT_VALUES_EQUAL(s.State.CleanSince.at("a").Since, TMonotonic::Seconds(100));
        // Consecutive clean sends 20 s apart continue the window; 30 s of clean sends is Healthy.
        s.Replies.SelfChecks.front().SentAt = TMonotonic::Seconds(120);
        s.Now = TMonotonic::Seconds(132);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        s.Replies.SelfChecks.front().SentAt = TMonotonic::Seconds(130);
        s.Now = TMonotonic::Seconds(142);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
        // A clean send more than one TTL after the previous one restarts the window.
        s.Replies.SelfChecks.front().SentAt = TMonotonic::Seconds(161);
        s.Now = TMonotonic::Seconds(162);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        UNIT_ASSERT_VALUES_EQUAL(s.State.CleanSince.at("a").Since, TMonotonic::Seconds(161));
        s.Refresh(191);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
    }

    Y_UNIT_TEST(WarmupContinuesAcrossExactlyOneTtlBetweenCleanSends) {
        TScenario s;
        s.Params.BscWarmup = s.Params.EvidenceTtl;
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        // The replacement clean send starts when the previous reply expires,
        // so there is no gap in the clean window.
        s.Now = s.Now + s.Params.EvidenceTtl;
        s.Replies.SelfChecks.front().SentAt = s.Now;
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
    }

    Y_UNIT_TEST(UnobservedBscRestartRequiresFullCleanWindow) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        s.Replies.SelfChecks.front().Classification = Classify("bsc_red");
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Failed);
        s.Replies.SelfChecks.front().Classification = {};
        s.Refresh(101);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        s.Refresh(130);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        s.Refresh(131);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Healthy);
    }

    Y_UNIT_TEST(OneSidedBscPartitionKeepsCleanWindowAndAbsentEndpointDoesNotStall) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        s.Evaluate();
        // b's unanswered request produces no reply; fallback is only an observation
        // from that side, while a's BSC reply remains clean for a.
        s.AddSelfCheck("b", Classify("fallback_red"));
        s.Refresh(130);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
        s.Replies.SelfChecks.pop_back();
        s.Refresh(131);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
    }

    // B6: an endpoint that returns from fallback to BSC mode saw a BSC outage;
    // the first BSC replies after a restart can be clean by omission (Ov 3.2.5).
    Y_UNIT_TEST(EndpointReturningFromFallbackToBscRestartsTheWarmup) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        s.Evaluate();
        s.Refresh(130);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
        s.AddSelfCheck("b", Classify("fallback_grey"));
        s.Refresh(131);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
        s.Replies.SelfChecks.back().Classification = {};
        s.Refresh(132);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        s.Refresh(161);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        s.Refresh(162);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
    }

    Y_UNIT_TEST(NewestEvidenceOnlyUsesVerdictSupportingReplies) {
        TScenario s;
        s.Replies.SelfChecks.front().Classification = Classify("bsc_red");
        s.Replies.SelfChecks.front().SentAt = TMonotonic::Seconds(90);
        s.AddSelfCheck("b", Classify("fallback_grey"));
        s.AddConnectivity("b", true, true);
        auto evaluation = s.Evaluate();
        AssertVerdict(evaluation, "b", EPileVerdict::Failed);
        UNIT_ASSERT_VALUES_EQUAL(evaluation.Piles.at("b").NewestEvidenceSentAt, TMonotonic::Seconds(90));
        s.Replies.SelfChecks.front().Classification = Classify("fallback_grey");
        s.Replies.Connectivity.clear();
        s.AddConnectivity("b", false, true);
        s.Replies.Connectivity.front().Report.SentAt = TMonotonic::Seconds(95);
        evaluation = s.Evaluate();
        AssertVerdict(evaluation, "a", EPileVerdict::Lost);
        UNIT_ASSERT_VALUES_EQUAL(evaluation.Piles.at("a").NewestEvidenceSentAt, TMonotonic::Seconds(95));
    }

    // S8 (B6): a fresh fallback reply from the BSC-host pile resets the warm-up.
    Y_UNIT_TEST(FreshFallbackReplyFromBscHostResetsWarmupDespiteCachedBscReply) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        s.Evaluate();
        s.Refresh(130);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Healthy);
        // A second endpoint of the BSC-host pile answers in fallback mode now, while
        // a:2135's clean BSC reply sent at 130 stays fresh.
        s.AddSelfCheck("a", Classify("fallback_grey"));
        s.Replies.Endpoints.back().Endpoint = "a2:2135";
        s.Replies.SelfChecks.back().Endpoint = "a2:2135";
        s.Now = TMonotonic::Seconds(131);
        s.Replies.SelfChecks.back().SentAt = s.Now;
        const auto evaluation = s.Evaluate();
        AssertVerdict(evaluation, "a", EPileVerdict::Unknown);
        AssertVerdict(evaluation, "b", EPileVerdict::Unknown);
        UNIT_ASSERT(s.State.CleanSince.empty());
    }

    Y_UNIT_TEST(CachedBscReplyDoesNotSeedWarmupAfterHostFallback) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        s.Params.EvidenceTtl = TDuration::Seconds(8);
        s.Evaluate();
        for (ui64 time : {106, 112, 118, 124, 130}) {
            s.Refresh(time);
            s.Evaluate();
        }
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);

        s.Now = TMonotonic::Seconds(131);
        s.AddSelfCheck("a", Classify("fallback_grey"));
        s.Replies.Endpoints.back().Endpoint = "a2:2135";
        s.Replies.SelfChecks.back().Endpoint = "a2:2135";
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);

        s.Replies.Endpoints.back().Current = false;
        s.Now = TMonotonic::Seconds(132);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        for (ui64 time : {137, 144, 151, 158, 160}) {
            s.Refresh(time);
            AssertVerdict(s.Evaluate(), "a", EPileVerdict::Unknown);
        }
        s.Refresh(167);
        AssertVerdict(s.Evaluate(), "a", EPileVerdict::Healthy);
    }

    void CheckStageTwoWarmup(const TString& responder, TSelfCheckClassification conflict, bool fallbackOnly = false) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        s.Params.EvidenceTtl = TDuration::Seconds(8);
        s.Cluster.Piles["b"] = EPileState::NotSynchronized;
        s.Cluster.Piles["c"] = EPileState::Synchronized;
        s.AddConnectivity("a", true, false, false);
        UNIT_ASSERT(!s.Evaluate().Participating.contains("b"));

        s.Now = TMonotonic::Seconds(101);
        const auto cached = s.Replies.SelfChecks.front();
        if (fallbackOnly) {
            s.Replies.SelfChecks.clear();
        }
        s.AddSelfCheck(responder, std::move(conflict));
        s.Replies.Endpoints.back().Endpoint = responder + "2:2135";
        s.Replies.SelfChecks.back().Endpoint = s.Replies.Endpoints.back().Endpoint;
        UNIT_ASSERT(!s.Evaluate().Participating.contains("b"));

        // Stage two starts without a role change. Only the pre-conflict BSC reply remains.
        s.Now = TMonotonic::Seconds(102);
        ++s.Cluster.Generation;
        s.Cluster.SentAt = s.Now;
        s.Replies.SelfChecks = {cached};
        s.Replies.Endpoints.back().Current = false;
        s.Replies.Connectivity.clear();
        s.AddConnectivity("a", true, true);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);

        for (ui64 time : {106, 112, 118, 124, 130}) {
            s.Refresh(time);
            AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        }
        s.Refresh(136);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Healthy);
    }

    Y_UNIT_TEST(HostFallbackBeforeStageTwoInvalidatesCachedCleanReply) {
        CheckStageTwoWarmup("a", Classify("fallback_grey"));
    }

    Y_UNIT_TEST(TruncatedBscBeforeStageTwoInvalidatesCachedCleanReply) {
        TSelfCheckClassification truncated;
        truncated.Truncated = true;
        CheckStageTwoWarmup("a", std::move(truncated));
    }

    Y_UNIT_TEST(FallbackOnlyBeforeStageTwoInvalidatesCachedCleanReply) {
        CheckStageTwoWarmup("c", Classify("fallback_grey"), true);
    }

    void CheckStageOneModeChange(bool returnToBsc) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        s.Params.EvidenceTtl = TDuration::Seconds(8);
        s.Cluster.Piles["b"] = EPileState::NotSynchronized;
        s.Cluster.Piles["c"] = EPileState::Synchronized;
        s.AddConnectivity("a", true, false, false);
        s.Now = TMonotonic::Seconds(101);
        s.AddSelfCheck("c", Classify("fallback_grey"));
        UNIT_ASSERT(!s.Evaluate().Participating.contains("b"));

        s.Now = TMonotonic::Seconds(103);
        if (returnToBsc) {
            s.Replies.SelfChecks.back().Classification = {};
            s.Replies.SelfChecks.back().SentAt = s.Now;
        } else {
            // Only the already observed non-host fallback remains current.
            s.Replies.Endpoints.front().Current = false;
            s.AddConnectivity("c", true, false, false);
        }
        UNIT_ASSERT(!s.Evaluate().Participating.contains("b"));
        s.Now = TMonotonic::Seconds(104);
        UNIT_ASSERT(!s.Evaluate().Participating.contains("b"));

        // Replaying the same evidence must not move the boundary to 104.
        UNIT_ASSERT_VALUES_EQUAL(s.State.CleanEvidenceFrom.at("b"), TMonotonic::Seconds(103));

        // At stage two only the BSC reply sent at 100 is visible again.
        ++s.Cluster.Generation;
        s.Cluster.SentAt = s.Now;
        s.Replies.Endpoints.front().Current = true;
        s.Replies.Endpoints.back().Current = false;
        s.Replies.Connectivity.clear();
        s.AddConnectivity("a", true, true);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        for (ui64 time : {106, 112, 118, 124, 130}) {
            s.Refresh(time);
            AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        }
        s.Refresh(136);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Healthy);
    }

    Y_UNIT_TEST(CachedFallbackBecomingSoleEvidenceBeforeStageTwoResetsWarmup) {
        CheckStageOneModeChange(false);
    }

    Y_UNIT_TEST(ReturnToBscBeforeStageTwoResetsWarmup) {
        CheckStageOneModeChange(true);
    }

    Y_UNIT_TEST(HostFallbackInterruptsWarmupEvenWhenAnotherEndpointReturnsToBsc) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        s.Params.EvidenceTtl = TDuration::Seconds(8);
        s.Now = TMonotonic::Seconds(98);
        s.Replies.SelfChecks.front().SentAt = s.Now;
        s.AddSelfCheck("b", Classify("fallback_grey"));
        s.AddSelfCheck("a", Classify("fallback_grey"));
        s.Replies.Endpoints.back().Endpoint = "a2:2135";
        s.Replies.SelfChecks.back().Endpoint = "a2:2135";
        s.Replies.SelfChecks.back().SentAt = TMonotonic::Seconds(96);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);

        s.Now = TMonotonic::Seconds(100);
        s.Replies.Endpoints.back().Current = false;
        s.Replies.SelfChecks.front().SentAt = TMonotonic::Seconds(99);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        UNIT_ASSERT(s.State.CleanSince.contains("b"));

        // The cached host fallback interrupts that window at 103, after
        // the returning endpoint sent its clean reply at 102.
        s.Now = TMonotonic::Seconds(103);
        s.Replies.Endpoints.back().Current = true;
        s.Replies.SelfChecks[1].Classification = {};
        s.Replies.SelfChecks[1].SentAt = TMonotonic::Seconds(102);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        s.Now = TMonotonic::Seconds(104);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        for (const auto t : {108, 114, 120, 126, 132, 138}) {
            s.Now = TMonotonic::Seconds(t);
            s.Replies.SelfChecks.front().SentAt = s.Now;
            AssertVerdict(s.Evaluate(), "b", t == 138 ? EPileVerdict::Healthy : EPileVerdict::Unknown);
        }
    }

    Y_UNIT_TEST(ReplayedHostFallbackDoesNotMoveWarmupCutoff) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        s.Params.EvidenceTtl = TDuration::Seconds(40);

        s.Now = TMonotonic::Seconds(102);
        s.AddSelfCheck("a", Classify("fallback_grey"));
        s.Replies.Endpoints.back().Endpoint = "a2:2135";
        s.Replies.SelfChecks.back().Endpoint = "a2:2135";
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);

        const auto cleanSentAt = TMonotonic::Seconds(130);
        s.Replies.SelfChecks.front().SentAt = cleanSentAt;
        s.Now = TMonotonic::Seconds(131);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        UNIT_ASSERT(!s.State.CleanSince.contains("b"));

        s.Replies.Endpoints.back().Current = false;
        s.Now = TMonotonic::Seconds(132);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        UNIT_ASSERT(s.State.CleanSince.contains("b"));
        UNIT_ASSERT_VALUES_EQUAL(s.State.CleanSince.at("b").Since, cleanSentAt);

        s.Now = TMonotonic::Seconds(161);
        s.Replies.SelfChecks.front().SentAt = TMonotonic::Seconds(160);
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Healthy);
    }

    Y_UNIT_TEST(GenerationLagPreservesWarmupWhileOldCleanEvidenceCannotProveHealth) {
        TScenario s;
        s.Params.BscWarmup = TDuration::Seconds(30);
        s.Params.EvidenceTtl = TDuration::Seconds(60);

        s.Now = TMonotonic::Seconds(101);
        TSelfCheckClassification red;
        red.Parts["b"] = EPart::RedPart;
        s.AddSelfCheck("b", std::move(red));
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);

        s.Now = TMonotonic::Seconds(102);
        s.Replies.SelfChecks.back().SentAt = s.Now;
        s.Replies.SelfChecks.back().Classification = {};
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        s.Now = TMonotonic::Seconds(132);
        s.Replies.SelfChecks.back().SentAt = s.Now;
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Healthy);

        s.Now = TMonotonic::Seconds(133);
        ++s.Cluster.Generation;
        s.Replies.Endpoints.back().Current = false;
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);

        s.Now = TMonotonic::Seconds(134);
        s.Replies.Endpoints.back().Current = true;
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Healthy);
    }

    // S10 (B7): a BSC RED part for a NOT_SYNCHRONIZED pile implies stage-2 participation.
    Y_UNIT_TEST(BscRedPartForStageTwoPileImpliesParticipation) {
        TScenario s;
        s.Cluster.Piles["b"] = EPileState::NotSynchronized;
        // No connectivity report at all; a's BSC reply attributes a RED part to b.
        s.Replies.SelfChecks.front().Classification = Classify("stage2");
        auto evaluation = s.Evaluate();
        UNIT_ASSERT(evaluation.Participating.contains("b"));
        UNIT_ASSERT(evaluation.Participation.contains("b"));
        UNIT_ASSERT(evaluation.Participation.at("b").Value == std::optional<bool>(true));
        AssertVerdict(evaluation, "b", EPileVerdict::Failed);
        // A clean reply proves nothing about the stage.
        s.Replies.SelfChecks.front().Classification = {};
        evaluation = s.Evaluate();
        UNIT_ASSERT(evaluation.Participating.contains("b"));
        AssertVerdict(evaluation, "b", EPileVerdict::Unknown);
        UNIT_ASSERT_VALUES_EQUAL(evaluation.Piles.at("b").Reasons.front(), "participation unknown");
        UNIT_ASSERT(evaluation.Participation.contains("b"));
        UNIT_ASSERT(!evaluation.Participation.at("b").Value);
    }

    // S11 (P1): binding connectivity reports count for self quorum.
    Y_UNIT_TEST(BindingReportsCountForSelfQuorum) {
        TScenario s;
        s.Replies.SelfChecks.front().Classification = Classify("fallback_grey");
        s.AddConnectivity("a", true, false);
        s.AddSelfCheck("b", Classify("fallback_grey"));
        s.AddConnectivity("b", false, true);
        for (auto& reply : s.Replies.Connectivity) {
            reply.Report.BindingInProgress = true;
        }
        const auto evaluation = s.Evaluate();
        UNIT_ASSERT_VALUES_EQUAL(evaluation.Connectivity.size(), 2);
        UNIT_ASSERT(evaluation.Piles.at("a").SelfQuorum);
        UNIT_ASSERT(evaluation.Piles.at("b").SelfQuorum);
        AssertVerdict(evaluation, "b", EPileVerdict::Unknown);
    }

    // S12 (P1): binding connectivity reports do not prove a pile Lost.
    Y_UNIT_TEST(BindingReportsDoNotProveLost) {
        TScenario s;
        s.Replies.SelfChecks.front().Classification = Classify("fallback_grey");
        s.AddConnectivity("a", true, false);
        s.Replies.Connectivity.front().Report.BindingInProgress = true;
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Unknown);
        s.Replies.Connectivity.front().Report.BindingInProgress = false;
        AssertVerdict(s.Evaluate(), "b", EPileVerdict::Lost);
    }

    // S16 (guard): a configured pile absent from the view is ignored until it appears in the view.
    Y_UNIT_TEST(ConfiguredPileAbsentFromViewIsIgnoredAndAppearingPileIsEvaluated) {
        TScenario s;
        // c is configured but absent from the view: its replies are not evidence.
        s.AddSelfCheck("c", Classify("bsc_red"));
        auto evaluation = s.Evaluate();
        UNIT_ASSERT(!evaluation.Piles.contains("c"));
        AssertVerdict(evaluation, "b", EPileVerdict::Healthy);
        s.Cluster.Piles["c"] = EPileState::Synchronized;
        evaluation = s.Evaluate();
        UNIT_ASSERT(evaluation.Piles.contains("c"));
        AssertVerdict(evaluation, "b", EPileVerdict::Unknown);
    }
}

} // namespace NBridgeSkipper
