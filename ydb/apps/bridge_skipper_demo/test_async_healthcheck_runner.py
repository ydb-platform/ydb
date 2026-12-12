#! /usr/bin/python3

import health as health_mod

import logging
import unittest

from concurrent.futures import Future
from subprocess import CompletedProcess, TimeoutExpired
from unittest.mock import call, patch


# Add custom TRACE log level (lower than DEBUG)
TRACE_LEVEL_NUM = 5
if not hasattr(logging, "TRACE"):
    logging.TRACE = TRACE_LEVEL_NUM
    logging.addLevelName(TRACE_LEVEL_NUM, "TRACE")

    def trace(self, message, *args, **kws):
        if self.isEnabledFor(TRACE_LEVEL_NUM):
            self._log(TRACE_LEVEL_NUM, message, args, **kws)

    logging.Logger.trace = trace


def make_completed_future(value):
    f = Future()
    f.set_result(value)
    return f


class TestAsyncHealthcheckRunner(unittest.TestCase):
    def setUp(self):
        self.initial_piles = {
            'pile1': ['host1', 'host2', 'host3'],
            'pile2': ['host1', 'host2', 'host3'],
        }
        self.runner = health_mod.AsyncHealthcheckRunner(path_to_cli='cli', initial_piles=self.initial_piles)
        self.runner._pile_list_uses_columns = True
        self.addCleanup(self.runner.stop)

    def _make_health_side_effect(self, responses_by_pile):
        def side_effect(path_to_cli, pile_name, endpoints, executor, ydb_auth_opts=None):
            results_map = {}
            for ep in endpoints:
                state, bad_list = responses_by_pile[pile_name].get(ep, ('GOOD', []))
                results_map[ep] = health_mod.EndpointHealthCheckResult(state, bad_list)
            return make_completed_future(health_mod.PileHealth(pile_name, results_map))
        return side_effect

    def _make_admin_side_effect(self, generation, states_map):
        def side_effect(path_to_cli, endpoints, executor, ydb_auth_opts=None, *, use_columns):
            piles = {name: health_mod.PileAdminItem(name, state) for name, state in states_map.items()}
            return make_completed_future(health_mod.PileAdminStates(generation, piles))
        return side_effect

    def _prime_quorum_health(self):
        # All GOOD everywhere to establish quorum_endpoints for both piles
        responses = {
            'pile1': {ep: ('GOOD', []) for ep in self.initial_piles['pile1']},
            'pile2': {ep: ('GOOD', []) for ep in self.initial_piles['pile2']},
        }
        with patch.object(health_mod, '_async_pile_health_check', side_effect=self._make_health_side_effect(responses)):
            self.runner._do_healthcheck()

    def test_case_1_all_good_and_admin_states(self):
        responses = {
            'pile1': {ep: ('GOOD', []) for ep in self.initial_piles['pile1']},
            'pile2': {ep: ('GOOD', []) for ep in self.initial_piles['pile2']},
        }
        with patch.object(health_mod, '_async_pile_health_check', side_effect=self._make_health_side_effect(responses)):
            self.runner._do_healthcheck()

        admin_states_case = {'pile1': 'PRIMARY', 'pile2': 'SYNCHRONIZED'}
        with patch.object(health_mod, '_async_fetch_pile_list', side_effect=self._make_admin_side_effect(1, admin_states_case)):
            self.runner._update_pile_lists()

        state = self.runner.get_health_state()
        self.assertEqual(state['pile1'].health.self_check_result, 'GOOD')
        self.assertEqual(state['pile1'].health.bad_piles, [])
        self.assertEqual(state['pile2'].health.self_check_result, 'GOOD')
        self.assertEqual(state['pile2'].health.bad_piles, [])
        self.assertEqual(set(state['pile1'].health.quorum_endpoints), set(self.initial_piles['pile1']))
        self.assertEqual(set(state['pile2'].health.quorum_endpoints), set(self.initial_piles['pile2']))
        self.assertIsNotNone(state['pile1'].admin_states)
        self.assertEqual(state['pile1'].admin_states.piles['pile1'].admin_reported_state, 'PRIMARY')
        self.assertEqual(state['pile2'].admin_states.piles['pile2'].admin_reported_state, 'SYNCHRONIZED')

    def test_case_2_primary_one_emergency_still_good(self):
        # Establish quorum for admin fetch step if used
        self._prime_quorum_health()

        responses = {
            'pile1': {
                'host1': ('GOOD', []),
                'host2': ('EMERGENCY', ['pile2']),
                'host3': ('GOOD', []),
            },
            'pile2': {ep: ('GOOD', []) for ep in self.initial_piles['pile2']},
        }
        with patch.object(health_mod, '_async_pile_health_check', side_effect=self._make_health_side_effect(responses)):
            self.runner._do_healthcheck()

        state = self.runner.get_health_state()
        self.assertEqual(state['pile1'].health.self_check_result, 'GOOD')
        self.assertEqual(state['pile1'].health.bad_piles, [])
        self.assertEqual(set(state['pile1'].health.quorum_endpoints), {'host1', 'host3'})

    def test_case_3_primary_two_emergency_now_bad_pile2(self):
        responses = {
            'pile1': {
                'host1': ('EMERGENCY', ['pile2']),
                'host2': ('EMERGENCY', ['pile2']),
                'host3': ('GOOD', []),
            },
            'pile2': {ep: ('GOOD', []) for ep in self.initial_piles['pile2']},
        }
        with patch.object(health_mod, '_async_pile_health_check', side_effect=self._make_health_side_effect(responses)):
            self.runner._do_healthcheck()

        state = self.runner.get_health_state()
        self.assertEqual(state['pile1'].health.self_check_result, 'EMERGENCY')
        self.assertIn('pile2', state['pile1'].health.bad_piles)
        self.assertEqual(set(state['pile1'].health.quorum_endpoints), {'host1', 'host2'})

    def test_case_4_mixed_results_no_majority_selfcheck(self):
        responses = {
            'pile1': {
                'host1': ('GOOD', []),
                'host2': ('EMERGENCY', ['pile2']),
                'host3': ('DEGRADED', ['pile1']),
            },
            'pile2': {ep: ('GOOD', []) for ep in self.initial_piles['pile2']},
        }
        with patch.object(health_mod, '_async_pile_health_check', side_effect=self._make_health_side_effect(responses)):
            self.runner._do_healthcheck()

        state = self.runner.get_health_state()
        self.assertIsNone(state['pile1'].health.self_check_result)
        self.assertEqual(state['pile1'].health.bad_piles, [])
        self.assertEqual(state['pile1'].health.quorum_endpoints, [])

    def test_admin_states_primary_then_swap(self):
        # Ensure quorum endpoints exist
        self._prime_quorum_health()

        # First mapping: pile1 PRIMARY, pile2 SYNCHRONIZED
        with patch.object(health_mod, '_async_fetch_pile_list', side_effect=self._make_admin_side_effect(1, {'pile1': 'PRIMARY', 'pile2': 'SYNCHRONIZED'})):
            self.runner._update_pile_lists()
        state = self.runner.get_health_state()
        self.assertEqual(state['pile1'].admin_states.piles['pile1'].admin_reported_state, 'PRIMARY')
        self.assertEqual(state['pile2'].admin_states.piles['pile2'].admin_reported_state, 'SYNCHRONIZED')

        # New runner to test vice versa mapping cleanly
        runner2 = health_mod.AsyncHealthcheckRunner(path_to_cli='cli', initial_piles=self.initial_piles)
        runner2._pile_list_uses_columns = True
        self.addCleanup(runner2.stop)
        with patch.object(health_mod, '_async_pile_health_check', side_effect=self._make_health_side_effect({
            'pile1': {ep: ('GOOD', []) for ep in self.initial_piles['pile1']},
            'pile2': {ep: ('GOOD', []) for ep in self.initial_piles['pile2']},
        })):
            runner2._do_healthcheck()
        with patch.object(health_mod, '_async_fetch_pile_list', side_effect=self._make_admin_side_effect(1, {'pile1': 'SYNCHRONIZED', 'pile2': 'PRIMARY'})):
            runner2._update_pile_lists()
        state2 = runner2.get_health_state()
        self.assertEqual(state2['pile1'].admin_states.piles['pile1'].admin_reported_state, 'SYNCHRONIZED')
        self.assertEqual(state2['pile2'].admin_states.piles['pile2'].admin_reported_state, 'PRIMARY')

    def test_admin_states_generation_does_not_decrease(self):
        # Ensure quorum endpoints exist
        self._prime_quorum_health()

        # First, generation 2
        with patch.object(health_mod, '_async_fetch_pile_list', side_effect=self._make_admin_side_effect(2, {'pile1': 'PRIMARY', 'pile2': 'SYNCHRONIZED'})):
            self.runner._update_pile_lists()
        state = self.runner.get_health_state()
        self.assertEqual(state['pile1'].admin_states.generation, 2)
        self.assertEqual(state['pile2'].admin_states.generation, 2)

        # Then, generation 1 (should be ignored)
        with patch.object(health_mod, '_async_fetch_pile_list', side_effect=self._make_admin_side_effect(1, {'pile1': 'PRIMARY', 'pile2': 'SYNCHRONIZED'})):
            self.runner._update_pile_lists()
        state = self.runner.get_health_state()
        self.assertEqual(state['pile1'].admin_states.generation, 2)
        self.assertEqual(state['pile2'].admin_states.generation, 2)


class TestPileListPolling(unittest.TestCase):
    def setUp(self):
        self.endpoints = ["host1", "host2"]
        self.auth_opts = ["--profile", "observer"]
        self.runner = health_mod.AsyncHealthcheckRunner("cli", {"pile1": self.endpoints}, ydb_auth_opts=self.auth_opts)
        self.addCleanup(self.runner.stop)
        health = health_mod.PileHealth(
            "pile1", {endpoint: health_mod.EndpointHealthCheckResult("GOOD", []) for endpoint in self.endpoints}
        )
        self.runner._pile_world_views["pile1"].health = health

    def test_colored_help_selects_projected_polling(self):
        csv_result = CompletedProcess(
            "cli", 0, stdout=b'Pile,PileState,Generation\n"pile,1",PRIMARY,42\n,NOT_PROVISIONED,42\n'
        )
        help_result = CompletedProcess("cli", 0, b"  \x1b[1;32m--columns\x1b[0m COLUMN,...\n")
        with patch.object(health_mod.subprocess, "run", return_value=help_result) as help_call:
            with patch.object(health_mod, "execute_cli_command_parallel", side_effect=[csv_result, None]) as poll:
                self.runner._update_pile_lists()
                self.runner._update_pile_lists()

        help_call.assert_called_once()
        cmd = ["admin", "cluster", "bridge", "list", "piles", "--format", "csv", "--columns", "Pile,PileState,Generation"]
        self.assertEqual(poll.call_args_list, [call("cli", cmd, self.endpoints, ydb_auth_opts=self.auth_opts)] * 2)
        state = self.runner.get_health_state()["pile1"].admin_states
        self.assertEqual(state.generation, 42)
        self.assertEqual(state.piles["pile,1"].admin_reported_state, "PRIMARY")
        self.assertEqual(state.piles[""].admin_reported_state, "INACTIVE")

    def test_legacy_cli_keeps_json_polling(self):
        json_result = CompletedProcess(
            "cli", 0, stdout=b'{"generation": 42, "piles": [{"pile_name": "pile1", "state": "PRIMARY"}]}'
        )
        with patch.object(health_mod.subprocess, "run", return_value=CompletedProcess("cli", 0, b"  --detailed\n")) as help_call:
            with patch.object(health_mod, "execute_cli_command_parallel", return_value=json_result) as poll:
                self.runner._update_pile_lists()
                self.runner._update_pile_lists()

        help_call.assert_called_once()
        cmd = ["admin", "cluster", "bridge", "list", "--format=json"]
        self.assertEqual(poll.call_args_list, [call("cli", cmd, self.endpoints, ydb_auth_opts=self.auth_opts)] * 2)
        state = self.runner.get_health_state()["pile1"].admin_states
        self.assertEqual(state.generation, 42)
        self.assertEqual(state.piles["pile1"].admin_reported_state, "PRIMARY")

    def test_legacy_cli_recovers_after_help_timeout(self):
        help_results = [TimeoutExpired("cli", 10), CompletedProcess("cli", 0, b"  --detailed\n")]
        json_result = CompletedProcess(
            "cli", 0, stdout=b'{"generation": 42, "piles": [{"pile_name": "pile1", "state": "PRIMARY"}]}'
        )
        with patch.object(health_mod.time, "monotonic", return_value=100.0) as clock:
            with patch.object(health_mod.subprocess, "run", side_effect=help_results) as help_call:
                with patch.object(health_mod, "execute_cli_command_parallel", side_effect=[None, None, json_result]) as poll:
                    with self.assertLogs(health_mod.logger, level="WARNING"):
                        self.runner._update_pile_lists()
                    clock.return_value += health_mod.PILES_REFRESH_INTERVAL_SECONDS
                    self.runner._update_pile_lists()
                    help_call.assert_called_once()

                    clock.return_value = 100.0 + health_mod.PILE_LIST_PROBE_RETRY_SECONDS
                    self.runner._update_pile_lists()

        self.assertEqual(help_call.call_count, 2)
        projected = ["admin", "cluster", "bridge", "list", "piles", "--format", "csv", "--columns", "Pile,PileState,Generation"]
        legacy = ["admin", "cluster", "bridge", "list", "--format=json"]
        self.assertEqual(poll.call_args_list, [
            call("cli", projected, self.endpoints, ydb_auth_opts=self.auth_opts),
            call("cli", projected, self.endpoints, ydb_auth_opts=self.auth_opts),
            call("cli", legacy, self.endpoints, ydb_auth_opts=self.auth_opts),
        ])
        state = self.runner.get_health_state()["pile1"].admin_states
        self.assertEqual(state.generation, 42)
        self.assertEqual(state.piles["pile1"].admin_reported_state, "PRIMARY")

    def test_successful_csv_stops_help_retries(self):
        csv_result = CompletedProcess("cli", 0, stdout=b"Pile,PileState,Generation\npile1,PRIMARY,42\n")
        with patch.object(health_mod.time, "monotonic", return_value=100.0) as clock:
            with patch.object(health_mod.subprocess, "run", side_effect=TimeoutExpired("cli", 10)) as help_call:
                with patch.object(health_mod, "execute_cli_command_parallel", return_value=csv_result) as poll:
                    with self.assertLogs(health_mod.logger, level="WARNING"):
                        self.runner._update_pile_lists()
                    clock.return_value += health_mod.PILE_LIST_PROBE_RETRY_SECONDS + 1
                    self.runner._update_pile_lists()

        help_call.assert_called_once()
        cmd = ["admin", "cluster", "bridge", "list", "piles", "--format", "csv", "--columns", "Pile,PileState,Generation"]
        self.assertEqual(poll.call_args_list, [call("cli", cmd, self.endpoints, ydb_auth_opts=self.auth_opts)] * 2)
        state = self.runner.get_health_state()["pile1"].admin_states
        self.assertEqual(state.generation, 42)

    def test_empty_or_inconsistent_csv_is_ignored(self):
        header = b"Pile,PileState,Generation\n"
        outputs = [
            header + b"pile1,PRIMARY,42\n",
            header + b"pile1,PRIMARY,43\npile2,SYNCHRONIZED,44\n",
            header,
        ]
        self.runner._pile_list_uses_columns = True
        with patch.object(
            health_mod, "execute_cli_command_parallel",
            side_effect=[CompletedProcess("cli", 0, stdout) for stdout in outputs],
        ):
            for _ in outputs:
                self.runner._update_pile_lists()
                state = self.runner.get_health_state()["pile1"].admin_states
                self.assertEqual(state.generation, 42)
                self.assertEqual(list(state.piles), ["pile1"])


if __name__ == '__main__':
    unittest.main()
