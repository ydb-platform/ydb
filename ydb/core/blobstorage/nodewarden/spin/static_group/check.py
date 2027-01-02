#!/usr/bin/env python3
"""Check static group voting, configuration changes and Bridge failover."""

import argparse
from collections import Counter
import json
from pathlib import Path
import shutil
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spin_runner import classify_search, execute


# Each negative control must reach its own assertion or liveness cycle.
CASES = {
    "bootstrap": ("bootstrap", "", None),
    "bootstrap_two_dcs": ("bootstrap", "WEAK_BOOTSTRAP", "surviving"),
    "bootstrap_without_founders": ("bootstrap", "SELF_AUTHORIZE", "adopted"),
    "block_4_2": ("geometry", "", None),
    "mirror_3_dc": ("geometry", "MIRROR", None),
    "target_only": ("geometry", "MIRROR TARGET_ONLY", "witnesses"),
    "erased_voter": ("geometry", "MIRROR REUSE_PATH", "witnesses"),
    "require_old_after_commit": ("geometry", "MIRROR REQUIRE_OLD", "available"),
    "lost_transfer": ("geometry", "MIRROR REQUIRE_PROGRESS", "available"),
    "resume_on_destination": ("ballot", "WITNESS_TRANSFER", "partialTransfer"),
    "turnover": ("ballot", "", None),
    "require_checkpoint": ("ballot", "REQUIRE_CHECKPOINT", "fresh.phase"),
    "reject_replay": ("ballot", "REJECT_REPLAY", "fresh.phase"),
    "check_base_only": ("ballot", "CHECK_BASE_ONLY", "latest>0 lastOK>0"),
    "ignore_accepted": ("ballot", "IGNORE_ACCEPTED", "!(chosen["),
    "lowest_ballot": ("ballot", "LOWEST_BALLOT", "!(chosen["),
    "late_accept": ("ballot", "STALE_WRITE", "!(chosen["),
    "late_commit": ("ballot", "STALE_COMMIT", "fresh.phase"),
    "early_apply": ("ballot", "EARLY_APPLY", "confirmed"),
    "forget_child": ("ballot", "CLEAR_CHILD", "inherited==lastOK"),
    "stale_fresh": ("ballot", "BLIND_FRESH", "fresh.value>0 lastOK>0"),
    "restore": ("restore", "", None),
    "fresh_only": ("restore", "FRESH_ONLY", "votesX"),
    "reuse_checkpoint": ("restore", "REUSE_CHECKPOINT", "votesX"),
    "reuse_replay": ("restore", "REUSE_REPLAY", "votesX"),
    "rollback": ("rollback", "", None),
    "rollback_mixed_root": ("rollback", "MIXED", "base==2"),
    "rollback_without_recovery": ("rollback", "SKIP_RECOVERY", "base+1"),
    "rollback_on_accept": ("rollback", "EARLY_OK", "installed"),
    "rollback_static_only": ("rollback", "STATIC_ONLY", "observed&7"),
    "rollback_direct_downgrade": ("rollback", "DIRECT_DOWNGRADE", "reads&~(promises)"),
    "rollback_with_promise": ("rollback", "KEEP_PROMISE", "observed promises"),
    "rollback_prepare_only": ("rollback", "PREPARE_ONLY", "installed"),
    "rollback_late_write": ("rollback", "LATE_WRITE", "observed installed"),
    "rollback_after_expand": ("exit_after_expand", "", None),
    "rollback_without_exit_check": ("exit_after_expand", "SKIP_EXIT_CHECK", "installed>"),
    "rollback_catchup": ("catchup", "", None),
    "rollback_without_fresh": ("catchup", "SKIP_FRESH", "target==5"),
    "rollback_without_cas": ("catchup", "SKIP_CAS", "accepted==7"),
    "return": ("return", "", None),
    "stop_at_old_root": ("return", "LEGACY_GATE", "cycle"),
    "no_contact": ("return", "NO_CONTACT", "cycle"),
    "bridge": ("bridge", "", None),
    "bridge_child": ("bridge", "CHILD", None),
    "bridge_progress": ("bridge", "PROGRESS", None),
    "bridge_progress_turnover": ("bridge", "PROGRESS CRASHES=6", None),
    "bridge_progress_early_trim": ("bridge", "PROGRESS EARLY_TRIM", "cycle"),
    "bridge_progress_stale_guid": ("bridge", "PROGRESS STALE_GUID", "guid[disconnectState] disconnectTag"),
    "bridge_progress_generation_only": ("bridge", "PROGRESS GENERATION_ONLY", "assert(!(acceptsFork))"),
    "bridge_progress_skip_reverse": ("bridge", "PROGRESS SKIP_REVERSE", "assert(!(acceptsFork))"),
    "bridge_progress_queue": ("bridge", "PROGRESS HOLD_QUEUE", "cycle"),
    "bridge_progress_wait": ("bridge", "PROGRESS WAIT_OFFLINE", "cycle"),
    "bridge_progress_forget": ("bridge", "PROGRESS FORGET_CHOICE", "cycle"),
    "bridge_progress_stale": ("bridge", "PROGRESS STALE_WRITE", "previous&diskC"),
    "bridge_progress_crashes": ("bridge", "PROGRESS WITNESS_RECOVERY", "cuts&1 cuts&16"),
    "bridge_stale_roles": ("bridge", "STALE_ROLES", "p==primary q=="),
    "bridge_raw_promoted": ("bridge", "RAW_PROMOTED", "p==primary q=="),
    "bridge_trim_unpublished": ("bridge", "CHILD EARLY_TRIM", "oldest<=checkpointC"),
    "bridge_stale_guid": ("bridge", "STALE_GUID", "generation==(base+1)"),
    "bridge_legacy_confirmation": ("bridge", "LEGACY_CONFIRM", "assert(confirmed)"),
    "bridge_lost_reply": ("bridge", "LOST_REPLY", "first.votes!=live first.replies"),
    "bridge_ignore_accepted": ("bridge", "IGNORE_ACCEPTED", "oldVotes"),
    "bridge_late_replace": ("bridge", "LATE_REPLACE", "oldVotes"),
    "bridge_forget_disconnect": ("bridge", "DROP_OFF", "decision adopted"),
    "bridge_wait_both": ("bridge", "WAIT_BOTH", "retry.phase"),
    "bridge_lower_ballot": ("bridge", "LOWEST", "decision adopted"),
    "bridge_without_parent": ("bridge", "NO_PARENT", "retry.phase"),
    "bridge_quorums": ("bridge_quorums", "", None),
    "bridge_pooled_votes": ("bridge_quorums", "POOLED", "votes&prepare"),
    "bridge_opposite_failovers": ("bridge_quorums", "OPPOSITE", "votes&prepare"),
    "bridge_primary_only": ("bridge_quorums", "PRIMARY_ONLY", "surviving"),
    "bridge_early_rejoin": ("bridge_quorums", "EARLY_REJOIN", "rejoined"),
    "bridge_allocated_voter": ("bridge_quorums", "VOTE_WHEN_ALLOCATED", "removed added"),
    "bridge_skip_rejoin_commit": ("bridge_quorums", "SKIP_REJOIN_COMMIT", "recovered"),
    "bridge_reuse_pile_slot": ("bridge_quorums", "REUSE_SLOT", "recovered"),
    "bridge_move": ("bridge_move", "", None),
    "bridge_move_target_only": ("bridge_move", "TARGET_ONLY", "chosen moved"),
    "bridge_move_skip_transfer": ("bridge_move", "SKIP_TRANSFER", "newRead&pending"),
    "bridge_move_stale_prepare": ("bridge_move", "TRUST_OLD_PREPARE", "child inherited"),
    "bridge_move_skip_prepare": ("bridge_move", "SKIP_NEW_PREPARE", "child inherited"),
    "bridge_lease_move": ("bridge_lease_move", "", None),
    "bridge_lease_move_unproven": ("bridge_lease_move", "UNPROVEN_PARENT", "applied elapsed sentAt"),
    "bridge_lease_move_early": ("bridge_lease_move", "START_AT_PARENT", "applied elapsed sentAt"),
    "bridge_lease_move_reports_only": ("bridge_lease_move", "REPORTS_ONLY", "applied elapsed sentAt"),
    "bridge_lease_move_no_margin": ("bridge_lease_move", "NO_MARGIN", "applied elapsed sentAt"),
    "bridge_lease_move_require_old": ("bridge_lease_move", "REQUIRE_OLD", "assert(applied)"),
    "bridge_lease": ("bridge_lease", "", None),
    "bridge_lease_transition": ("bridge_lease", "OLD_BEATS JOINT", None),
    "bridge_old_beats": ("bridge_lease", "OLD_BEATS", "applied acks"),
    "bridge_early_apply": ("bridge_lease", "SKIP_GATE", "applied acks"),
    "bridge_stale_ack": ("bridge_lease", "STALE_ACK", "applied acks"),
}


def check(directory, name, timeout):
    model, options, expected = CASES[name]
    source = model + ".pml"
    flags = ["-D" + option for option in options.split()]
    directory.mkdir()
    shutil.copyfile(Path(__file__).with_name(source), directory / source)
    liveness = model == "return" or "PROGRESS" in options.split()
    commands = [
        ["spin", "-a", *flags, source],
        ["cc", "-O1", "-DMEMLIM=512", "-o", "pan", "pan.c"],
        ["./pan", "-b", "-m10000", "-w20", *(["-a"] if liveness else [])],
    ]
    result = {"case": name, "expected": expected, "stages": []}

    def run(command, stage):
        run_info, output = execute(command, directory, stage + ".log", timeout)
        result["stages"].append(run_info)
        return run_info, output

    for command, stage in zip(commands, ("generate", "compile", "search")):
        info, output = run(command, stage)
        if info["timed_out"] or info["returncode"]:
            return dict(result, status="INCOMPLETE", reason=stage)

    status, reason, metrics = classify_search(info, output)
    if status == "PASS" and expected:
        status, reason = "CONTROL_FAILED", "expected counterexample missing"
    elif status == "FAIL":
        replay, trace = run(["spin", "-t", "-p", *flags, source], "trail")
        if not replay["timed_out"] and not replay["returncode"]:
            if expected == "cycle" and reason == "acceptance cycle" and "START OF CYCLE" in trace:
                status = "EXPECTED_COUNTEREXAMPLE"
            elif expected and expected != "cycle" and any(
                "text of failed assertion" in line and all(token in line.replace(" ", "") for token in expected.split())
                for line in trace.splitlines()
            ):
                status, reason = "EXPECTED_COUNTEREXAMPLE", expected
                if name in ("resume_on_destination", "bridge_lost_reply", "bridge_progress_crashes"):
                    status = "WITNESS"
    return dict(result, status=status, reason=reason, metrics=metrics)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", action="append", choices=CASES, dest="cases")
    parser.add_argument("--timeout", type=int, default=90, help="Seconds per subprocess")
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    output = Path(tempfile.mkdtemp(prefix="distconf-static-group-"))
    print(f"Artifacts: {output}", flush=True)
    results = []
    for name in dict.fromkeys(args.cases or CASES):
        try:
            result = check(output / name, name, args.timeout)
        except OSError as error:
            result = dict(case=name, status="SETUP_FAILED", reason=str(error))
        results.append(result)
        print(name, result["status"], result["reason"], flush=True)
        (output / "summary.json").write_text(json.dumps(results, indent=2) + "\n")
    counts = Counter(result["status"] for result in results)
    print(dict(counts))
    return int(bool(counts.keys() - {"PASS", "EXPECTED_COUNTEREXAMPLE", "WITNESS"}))


if __name__ == "__main__":
    sys.exit(main())
