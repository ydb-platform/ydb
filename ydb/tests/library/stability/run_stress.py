import json
import traceback
import uuid
import allure
import logging
import random
import shlex
import time as time_module
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from typing import NamedTuple, Optional, Union
from ydb.tests.olap.lib.ydb_cluster import YdbCluster

from ydb.tests.library.stability.utils.results_models import (
    StressUtilDeployResult,
    StressUtilTestResults,
    StressUtilNodeResult,
    StressUtilResult,
    StressUtilRunResult
)
from ydb.tests.library.stability.deploy import StressUtilDeployer

from ydb.tests.library.stability.utils.remote_execution import execute_command
from ydb.tests.library.stability.utils.workload_logs import (
    build_redirected_workload_command,
    build_workload_tail_command,
    make_log_id,
    parse_workload_trailer,
)


_FAILED_RUN_RETRY_DELAY_SECONDS = 10
# Allow CLI startup and shutdown, including the ~101s TPC-C terminal warmup.
_WORKLOAD_TIMEOUT_GRACE_SECONDS = 180
_PRE_POST_COMMAND_TIMEOUT_SECONDS = 3600


class WorkloadRunOutcome(NamedTuple):
    """One workload iteration. Log text stays in files on the executing host."""

    success: bool
    execution_time: float
    is_timeout: bool
    stdout_path: Optional[str] = None
    stderr_path: Optional[str] = None
    stdout_bytes: Optional[int] = None
    stderr_bytes: Optional[int] = None
    error: Optional[str] = None


@contextmanager
def _scheduled_nemesis(deployer, names):
    if not names:
        yield
        return

    cancelled = threading.Event()
    starter = threading.Thread(target=deployer.delayed_nemesis_start, args=(15, names, cancelled))
    starter.start()
    try:
        yield
    finally:
        # The caller checks nemesis_started immediately after the workload phase.
        cancelled.set()
        starter.join()


class StressRunExecutor:
    def __init__(self, ignore_stderr_content, event_process_mode, database, nodes):
        self.database = database
        self._ignore_stderr_content = ignore_stderr_content
        self.event_process_mode = event_process_mode
        self.run_counter_lock = threading.Lock()
        self.run_counter = 0
        self.nodes = nodes
        self.test_run_uuid = uuid.uuid4().hex[:8]

    def __substitute_variables_in_template(
        self,
        command_args_template: str,
        target_node: 'YdbCluster.Node',  # Forward reference
        run_config: dict
    ) -> str:
        """
        Substitutes variables in command_args template

        Supported variables:
        - {node_host} - node host
        - {bridge_pile_arg} - optional bridge pile argument of the target node
        - {compute_monitoring_args} - monitoring endpoints of all database execution nodes
        - {slot_kafka_port} - kafka proxy port of a random compute slot on the same host
        - {iteration_num} - iteration number
        - {thread_id} - thread ID (usually node host)
        - {run_id} - unique run ID
        - {timestamp} - run timestamp
        - {database} - run database without leading '/'
        - {uuid} - short UUID
        - {test_run_uuid} - stable UUID shared across all nodes for this test run

        Args:
            command_args_template: Command line arguments template
            target_node: Target node for execution
            run_config: Run configuration

        Returns:
            String with substituted variables
        """

        # Get variable values
        node_host = target_node.host
        iteration_num = run_config.get("iteration_num", 1)
        thread_id = run_config.get("thread_id", node_host)
        database = run_config.get("database", 'Root/db1')
        timestamp = int(time_module.time())
        short_uuid = uuid.uuid4().hex[:8]

        # Create unique run_id
        run_id = f"{node_host}_{iteration_num}_{timestamp}"

        substitutions = {
            "{node_host}": node_host,
            "{database}": database,
            "{iteration_num}": str(iteration_num),
            "{thread_id}": str(thread_id),
            "{run_id}": run_id,
            "{timestamp}": str(timestamp),
            "{uuid}": short_uuid,
            "{global_run_id}": str(self.run_counter),
            "{test_run_uuid}": self.test_run_uuid or "",
        }

        if "{bridge_pile_arg}" in command_args_template:
            # When the viewer omits the name, let NodeBroker resolve the implicit pile.
            pile = target_node.bridge_pile_name
            substitutions["{bridge_pile_arg}"] = "" if pile is None else f"--bridge-pile-name={shlex.quote(pile)}"

        if "{compute_monitoring_args}" in command_args_template:
            # Checkpoint coordinators and lookup actors can run on different slots.
            compute = [node for node in self.nodes if node.role == YdbCluster.Node.Role.COMPUTE]
            endpoints = sorted({f"http://{node.host}:{node.mon_port}" for node in compute or self.nodes if node.mon_port})
            substitutions["{compute_monitoring_args}"] = " ".join(
                f"--mon-endpoint {shlex.quote(endpoint)}" for endpoint in endpoints
            )

        if "{slot_kafka_port}" in command_args_template:
            kafka_ports = [
                dyn_node.kafka_port
                for dyn_node in self.nodes
                if dyn_node.host == node_host and dyn_node.role == YdbCluster.Node.Role.COMPUTE
            ]
            substitutions["{slot_kafka_port}"] = str(random.choice(kafka_ports or [0]))

        # Perform substitutions
        result = command_args_template
        for placeholder, value in substitutions.items():
            result = result.replace(placeholder, value)

        return result

    def execute_stress_runs(
        self,
        stress_deployer: StressUtilDeployer,
        workload_params: dict[str, dict],
        duration_value: float,
        preparation_result: dict[str, Union[set[str], float, dict[str, StressUtilDeployResult]]],
        nemesis: bool = False,
    ) -> dict[str, Union[StressUtilTestResults, int, float, set, dict]]:
        """
        PHASE 2: Parallel workload execution on all nodes

        Args:
            stress_deployer: Stress test deployer instance
            workload_params: Dictionary of workload configurations
            duration_value: Execution duration in seconds
            preparation_result: Preparation phase results
            nemesis: Whether to start nemesis service

        Returns:
            StressUtilTestResults object containing:
            - overall_result: Aggregated test results
            - successful_runs: Count of successful runs
            - total_runs: Total count of runs
            - total_execution_time: Total execution time
            - workload_start_time: Timestamp when workload started
            - deployed_nodes: Nodes where workload was deployed
            - node_results: Individual node results
        """

        with allure.step("Phase 2: Execute workload runs in parallel"):
            deployed_nodes = preparation_result["deployed_nodes"]
            execution_result = StressUtilTestResults()
            preparation_failures = preparation_result.get("preparation_failures", {})
            for reason in preparation_failures.values():
                execution_result.add_error(reason)

            execution_result.start_time = time_module.time()
            if not deployed_nodes:
                logging.error("No deployed nodes available for execution")
                return {
                    # "overall_result": overall_result,
                    "successful_runs": 0,
                    "total_runs": 0,
                    "total_execution_time": 0,
                    "workload_start_time": time_module.time(),
                    "deployed_nodes": [],
                }

            # Parallel execution on all nodes
            with allure.step(
                f"Execute workload in parallel on {len(preparation_result['total_hosts'])} nodes"
            ):
                workload_start_time = time_module.time()

                # Function to execute workload on a single node
                def execute_on_node(workload_config, stress_name, node) -> StressUtilNodeResult:
                    node_host = node['node'].host
                    deployed_binary_path = node['binary_path']

                    node_result = StressUtilNodeResult()
                    node_result.stress_name = stress_name
                    node_result.node = node['node']
                    node_result.host = node_host
                    node_result.runs = []
                    start_time = time_module.time()
                    node_result.start_time = time_module.time()
                    node_result.total_execution_time = 0

                    logging.info(f"Starting execution on node {node_host}")

                    planned_end_time = node_result.start_time + duration_value

                    run_duration = duration_value
                    current_iteration = 0
                    # Execute plan for this node
                    with allure.step(
                        f"Execute workload {stress_name} on {node_host}"
                    ):
                        while time_module.time() < planned_end_time:
                            with self.run_counter_lock:
                                self.run_counter += 1

                            # Use iter_N format without adding iter_ prefix in _execute_single_workload_run
                            # since it will be added there
                            run_name = f"{stress_name}_{node_host}_iter_{current_iteration}"

                            # Set flag that iter_ prefix is already added
                            run_config_copy = {}
                            run_config_copy["iteration_num"] = current_iteration
                            run_config_copy["node_host"] = node_host
                            run_config_copy["duration"] = round(run_duration)
                            for key in ("timeout_grace_seconds", "attach_timings"):
                                if key in workload_config:
                                    run_config_copy[key] = workload_config[key]
                            run_config_copy["node_role"] = node['node'].role
                            run_config_copy["database"] = self.database
                            run_config_copy["thread_id"] = (
                                node_host  # Thread identifier - node host
                            )

                            # Execute one run. Full logs stay on the node;
                            # the result keeps only a bounded tail.
                            outcome = self._execute_single_workload_run(
                                deployed_binary_path,
                                node['node'],
                                run_name,
                                ' '.join(workload_config['args']),
                                '--duration',
                                run_config_copy,
                            )

                            # Save run result
                            run_result = StressUtilRunResult()
                            run_result.run_config = run_config_copy
                            run_result.iteration_number = current_iteration
                            run_result.is_success = outcome.success
                            run_result.is_timeout = outcome.is_timeout
                            run_result.execution_time = outcome.execution_time
                            run_result.start_time = start_time
                            run_result.end_time = time_module.time()
                            run_result.stdout_path = outcome.stdout_path
                            run_result.stderr_path = outcome.stderr_path
                            run_result.stdout_bytes = outcome.stdout_bytes
                            run_result.stderr_bytes = outcome.stderr_bytes

                            start_time = time_module.time()
                            node_result.runs.append(run_result)

                            # Update node statistics
                            node_result.total_execution_time += outcome.execution_time
                            if outcome.success:
                                logging.info(
                                    f"Run {current_iteration} on {node_host} completed successfully"
                                )
                            else:
                                logging.warning(
                                    f"Run {current_iteration} on {node_host} failed. "
                                    f"Continuing after {_FAILED_RUN_RETRY_DELAY_SECONDS}s delay"
                                )

                            remaining_time = planned_end_time - time_module.time()
                            if remaining_time > 0:
                                retry_delay = (
                                    remaining_time
                                    if outcome.success
                                    else min(
                                        _FAILED_RUN_RETRY_DELAY_SECONDS,
                                        remaining_time,
                                    )
                                )
                                time_module.sleep(retry_delay)
                            current_iteration += 1
                            run_duration = planned_end_time - time_module.time()

                        node_result.end_time = time_module.time()
                        allure.attach(
                            json.dumps(node_result.to_dict(), indent=2),
                            "Execution summary",
                            attachment_type=allure.attachment_type.JSON,
                        )
                    logging.info(
                        f"Execution on {node_host} completed: "
                        f"{node_result.get_successful_runs()}/{node_result.get_total_runs()} successful"
                    )

                    return node_result

                ready = []
                for name, config in workload_params.items():
                    result = StressUtilResult()
                    execution_result.stress_util_runs[name] = result
                    result.execution_args = config['args']
                    result.start_time = time_module.time()
                    result.end_time = result.start_time
                    for node in deployed_nodes[name].nodes:
                        host = node['node'].host
                        if (name, host) in preparation_failures:
                            result.preparation_failures[host] = preparation_failures[name, host]
                        else:
                            ready.append((name, node))

                names = list(dict.fromkeys(name for name, _ in ready)) if nemesis else []
                with (
                    _scheduled_nemesis(stress_deployer, names),
                    ThreadPoolExecutor(max_workers=max(1, len(ready))) as executor,
                ):
                    future_to_node = {
                        executor.submit(execute_on_node, workload_params[name], name, node): (name, node)
                        for name, node in ready
                    }

                    for future in as_completed(future_to_node):
                        try:
                            node_result = future.result()
                            execution_result.stress_util_runs[node_result.stress_name].end_time = time_module.time()
                            execution_result.stress_util_runs[node_result.stress_name].node_runs[node_result.host] = node_result
                        except Exception as e:
                            node_plan = future_to_node[future]
                            node_host = node_plan[1]['node'].host
                            logging.error(
                                f"Error executing on {node_host}: {e}")
                            logging.error(traceback.format_exc())
                            # Add error information
                            error_result = StressUtilNodeResult()
                            error_result.node = node_plan[1]['node']
                            error_result.host = node_host
                            error_result.stress_name = node_plan[0]
                            error_result.runs = []
                            error_result.total_execution_time = 0
                            execution_result.stress_util_runs[node_plan[0]].node_runs[node_host] = error_result

                # Process results from all nodes
                successful_runs = sum(execution_result.get_stress_successful_runs(stress_name) for stress_name in execution_result.stress_util_runs.keys())
                total_runs = sum(execution_result.get_stress_total_runs(stress_name) for stress_name in execution_result.stress_util_runs.keys())
                total_execution_time = time_module.time() - workload_start_time

                logging.info(
                    f"Parallel execution completed: {successful_runs}/{total_runs} successful runs "
                    f"on {max(len(nodes.nodes) for nodes in deployed_nodes.values())} nodes"
                )
                execution_result.end_time = time_module.time()
                return {
                    "overall_result": execution_result,
                    "successful_runs": successful_runs,
                    "total_runs": total_runs,
                    "total_execution_time": total_execution_time,
                    "workload_start_time": workload_start_time,
                    "deployed_nodes": deployed_nodes,
                }

    def run_pre_nemesis_commands(
        self,
        workload_params: dict,
        deployed_nodes: dict,
    ) -> dict[tuple[str, str], str]:
        """Run pre-nemesis commands (e.g. data import) synchronously on all nodes.

        Collects workloads that have 'pre_nemesis_args', runs them in parallel,
        and waits for all to complete before returning.  Returns preparation failures keyed by workload and host.
        """
        tasks = []
        for name, workload_config in workload_params.items():
            if 'pre_nemesis_args' not in workload_config:
                continue
            if name not in deployed_nodes:
                continue
            for node in deployed_nodes[name].nodes:
                tasks.append((name, workload_config, node))

        if not tasks:
            return {}

        unique_hosts = set(node['node'].host for _, _, node in tasks)
        logging.info(f"Running pre-nemesis commands for {len(tasks)} node(s)")

        def run_one(name, workload_config, node):
            node_host = node['node'].host
            run_config = {
                "iteration_num": 0,
                "node_host": node_host,
                "duration": _PRE_POST_COMMAND_TIMEOUT_SECONDS,
                "database": self.database,
            }
            run_name = f"{name}_{node_host}_pre_nemesis"
            with allure.step(f"Execute pre-nemesis for workload {name} on {node_host}"):
                outcome = self._execute_single_workload_run(
                    node['binary_path'],
                    node['node'],
                    run_name,
                    ' '.join(workload_config['pre_nemesis_args']),
                    None,
                    run_config,
                )
                result_dict = {
                    "name": name, "host": node_host,
                    "success": outcome.success, "execution_time": round(outcome.execution_time, 2),
                    "is_timeout": outcome.is_timeout,
                    "command": run_config.get("run_command", ""),
                    "stdout_path": outcome.stdout_path, "stderr_path": outcome.stderr_path,
                }
                allure.attach(json.dumps(result_dict, indent=2), "Execution summary",
                              attachment_type=allure.attachment_type.JSON)
                if not outcome.success:
                    raise RuntimeError(
                        f"Pre-nemesis command for {name} on {node_host} failed "
                        f"(timeout={outcome.is_timeout}): {outcome.error or outcome.stderr_path}"
                    )
                else:
                    logging.info(f"Pre-nemesis command for {name} on {node_host} succeeded")

        with allure.step(f"Execute pre-nemesis commands on {len(unique_hosts)} nodes"):
            with ThreadPoolExecutor(max_workers=len(tasks)) as executor:
                futures = {
                    executor.submit(run_one, name, wc, node): (name, node['node'].host)
                    for name, wc, node in tasks
                }
                failures = {}
                for future in as_completed(futures):
                    try:
                        future.result()
                    except Exception as e:
                        name, host = futures[future]
                        failures[name, host] = f"Preparation failed for {name} on {host}: {e}"
                        logging.error(failures[name, host])
        return failures

    def run_post_nemesis_commands(
        self,
        workload_params: dict,
        deployed_nodes: dict,
    ) -> None:
        """Run post-nemesis commands (e.g. clean) synchronously on all nodes.

        Collects workloads that have 'post_nemesis_args', runs them in parallel,
        and waits for all to complete before returning.  Failures are logged but
        do not abort the test.
        """
        tasks = []
        for name, workload_config in workload_params.items():
            if 'post_nemesis_args' not in workload_config:
                continue
            if name not in deployed_nodes:
                continue
            for node in deployed_nodes[name].nodes:
                tasks.append((name, workload_config, node))

        if not tasks:
            return

        unique_hosts = set(node['node'].host for _, _, node in tasks)
        logging.info(f"Running post-nemesis commands for {len(tasks)} node(s)")

        def run_one(name, workload_config, node):
            node_host = node['node'].host
            run_config = {
                "iteration_num": 0,
                "node_host": node_host,
                "duration": _PRE_POST_COMMAND_TIMEOUT_SECONDS,
                "database": self.database,
            }
            run_name = f"{name}_{node_host}_post_nemesis"
            with allure.step(f"Execute post-nemesis for workload {name} on {node_host}"):
                outcome = self._execute_single_workload_run(
                    node['binary_path'],
                    node['node'],
                    run_name,
                    ' '.join(workload_config['post_nemesis_args']),
                    None,
                    run_config,
                )
                result_dict = {
                    "name": name, "host": node_host,
                    "success": outcome.success, "execution_time": round(outcome.execution_time, 2),
                    "is_timeout": outcome.is_timeout,
                    "command": run_config.get("run_command", ""),
                    "stdout_path": outcome.stdout_path, "stderr_path": outcome.stderr_path,
                }
                allure.attach(json.dumps(result_dict, indent=2), "Execution summary",
                              attachment_type=allure.attachment_type.JSON)
                if not outcome.success:
                    raise RuntimeError(
                        f"Post-nemesis command for {name} on {node_host} failed "
                        f"(timeout={outcome.is_timeout}): {outcome.error or outcome.stderr_path}"
                    )
                else:
                    logging.info(f"Post-nemesis command for {name} on {node_host} succeeded")

        with allure.step(f"Execute post-nemesis commands on {len(unique_hosts)} nodes"):
            with ThreadPoolExecutor(max_workers=len(tasks)) as executor:
                futures = [executor.submit(run_one, name, wc, node) for name, wc, node in tasks]
                for future in as_completed(futures):
                    try:
                        future.result()
                    except Exception as e:
                        logging.warning(f"Post-nemesis command raised exception: {e}")

        logging.info("Post-nemesis commands completed")

    def _execute_single_workload_run(
        self,
        deployed_binary_path: str,
        target_node: 'YdbCluster.Node',  # Forward reference
        run_name: str,
        command_args_template: str,
        duration_param: str,
        run_config: dict,
    ) -> WorkloadRunOutcome:
        """
        Executes a single workload run with detailed logging and timeout handling.

        Workload stdout and stderr are redirected to files on ``target_node``.
        The test process receives only a short trailer (paths and sizes).
        A clean success deletes those files.

        Args:
            deployed_binary_path: Path to workload binary on target node
            target_node: Node object where workload will run
            run_name: Base name for the run (used in logging)
            command_args_template: Command arguments with placeholders
            duration_param: CLI parameter name for duration (e.g. '--duration')
            run_config: Dictionary containing:
                - duration: Planned run duration in seconds
                - iteration_num: Current iteration number
                - node_host: Target node hostname
                - node_role: Node role/type
                - thread_id: Worker thread identifier

        Returns:
            WorkloadRunOutcome. ``stdout_path`` and ``stderr_path`` are set only
            when the log files were kept on the node (failed or timed out run).
        """
        # Substitute variables in command_args_template for unique paths
        command_args = self.__substitute_variables_in_template(
            command_args_template, target_node, run_config
        )

        # Build command
        if duration_param is None:
            # Use command_args as-is (for backward compatibility)
            pass
        else:
            # Add duration parameter
            command_args = (
                f"{command_args} {duration_param} {
                    run_config['duration']}"
            )

        run_start_time = time_module.time()
        stdout_path = None
        stderr_path = None

        try:
            # Disable buffering so a killed run still leaves a partial file.
            env_exports = ['export YDB_STRESS_EXTENDED_RETRIES=1']
            if self.event_process_mode is not None:
                env_exports.append(
                    f'export YDB_STRESS_UTIL_EVENT_PROCESS_MODE={self.event_process_mode}'
                )
            env_prefix = ''.join(f'{e};' for e in env_exports)
            cmd = f"{env_prefix}stdbuf -o0 -e0 {deployed_binary_path} {command_args}"
            run_config['run_command'] = cmd
            log_id = make_log_id(run_name)
            first_attempt = run_config.get("iteration_num") == 0
            wrapped, stdout_path, stderr_path = build_redirected_workload_command(
                cmd, log_id, include_failure_tail=first_attempt,
                include_success_stdout=run_config.get("attach_timings", False),
            )
            run_timeout = run_config["duration"] + run_config.get("timeout_grace_seconds", _WORKLOAD_TIMEOUT_GRACE_SECONDS)

            execution_result = execute_command(
                target_node.host,
                wrapped,
                raise_on_error=False,
                timeout=int(run_timeout),
                raise_on_timeout=False,
            )

            info = parse_workload_trailer(execution_result.stdout)
            is_timeout = execution_result.is_timeout
            exit_code = execution_result.exit_code
            # A missing trailer means we could not prove stderr was empty.
            stderr_nonempty = True if not info.parsed else info.stderr_nonempty
            if self._ignore_stderr_content:
                success = not is_timeout and exit_code == 0
            else:
                success = (not stderr_nonempty) and not is_timeout and exit_code == 0

            logs_kept = (not info.parsed) or info.logs_kept
            if info.parsed and info.logs_kept:
                # Trailer paths are expanded on the host ($HOME/tmp/...).
                stdout_path = info.stdout_path or stdout_path
                stderr_path = info.stderr_path or stderr_path
            elif not logs_kept:
                stdout_path = None
                stderr_path = None

            execution_time = time_module.time() - run_start_time
            if success:
                logging.info("%s completed in %.1fs", run_name, execution_time)
                if run_config.get("attach_timings"):
                    timings = [line for line in (execution_result.stderr or "").splitlines() if line.startswith("STABILITY_TIMING ")]
                    if timings:
                        allure.attach("\n".join(timings), f"{run_name} timings", allure.attachment_type.TEXT)
            else:
                if first_attempt:
                    output = execution_result.stderr
                    # A timeout can interrupt the wrapper before it prints the trailer or log tails.
                    if is_timeout or not info.parsed:
                        try:
                            tails = execute_command(
                                target_node.host, build_workload_tail_command(log_id),
                                timeout=10, raise_on_error=False, raise_on_timeout=False,
                            )
                            output = "\n".join(filter(None, (output, tails.stdout)))
                        except Exception:
                            logging.exception("Could not read log tails for %s", run_name)
                    if output:
                        allure.attach(output, f"{run_name} failure output", allure.attachment_type.TEXT)
                logging.warning(
                    "%s failed in %.1fs timeout=%s stdout=%s stderr=%s",
                    run_name, execution_time, is_timeout, stdout_path, stderr_path,
                )

            return WorkloadRunOutcome(
                success=success,
                execution_time=execution_time,
                is_timeout=is_timeout,
                stdout_path=stdout_path,
                stderr_path=stderr_path,
                stdout_bytes=None if info.stdout_bytes is None or info.stdout_bytes < 0 else info.stdout_bytes,
                stderr_bytes=None if info.stderr_bytes is None or info.stderr_bytes < 0 else info.stderr_bytes,
            )
        except Exception as e:
            execution_time = time_module.time() - run_start_time
            error_msg = f"Exception in {run_name}: {e}"
            logging.error(error_msg)
            return WorkloadRunOutcome(
                success=False,
                execution_time=execution_time,
                is_timeout=False,
                stdout_path=stdout_path,
                stderr_path=stderr_path,
                error=error_msg,
            )
