from concurrent.futures import ThreadPoolExecutor, as_completed
import os
import shlex
import subprocess
import sys

from ydb.tests.stability.nemesis.internal.config import Settings, AgentSettings
from ydb.tools.cfg.config_yaml import load as load_cluster_yaml


def _get_app_dir() -> str:
    """Resolve the binary and relative install paths beside the invoked executable."""
    return os.path.dirname(os.path.abspath(sys.argv[0]))


def _ssh_base():
    args = [
        "ssh",
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-A",
    ]
    if user := os.getenv("SSH_USER"):
        args.extend(["-l", user])
    return args


def _run_external(argv: list, *, log_line: str, host: str | None = None) -> None:
    """
    Run a subprocess quietly: only our log_line on success.
    On failure, print captured stdout/stderr (rsync/ssh noise stays hidden when all is OK).
    """
    prefix = f"[{host}] " if host else ""
    print(f"{prefix}{log_line}")
    r = subprocess.run(argv, capture_output=True, text=True)
    if r.returncode != 0:
        parts = [f"{prefix}FAILED ({r.returncode}): {log_line}"]
        if r.stdout and r.stdout.strip():
            parts.append("--- stdout ---\n" + r.stdout.rstrip())
        if r.stderr and r.stderr.strip():
            parts.append("--- stderr ---\n" + r.stderr.rstrip())
        print("\n".join(parts), file=sys.stderr)
        raise RuntimeError(
            f"{prefix.rstrip()}{log_line} failed with exit code {r.returncode}"
        ) from None


def ensure_remote_install_dirs(host: str, settings: Settings) -> None:
    bin_dir = shlex.quote(settings.install_root.rstrip("/") + "/bin")
    _run_external(
        _ssh_base() + [host, f"sudo mkdir -p {bin_dir} && sudo test -d {bin_dir}"],
        log_line=f"ensure remote bin directory {bin_dir}",
        host=host,
    )


def _require_local_file(path: str) -> None:
    if not os.path.isfile(path):
        raise FileNotFoundError(f"Local file missing: {path}")


def upload_binary(host, settings: Settings, app_dir=None):
    if app_dir is None:
        app_dir = _get_app_dir()

    nemesis_binary = os.path.join(app_dir, "nemesis")
    _require_local_file(nemesis_binary)

    ssh_base = _ssh_base()
    ssh_rsh = shlex.join(ssh_base)
    root = settings.install_root.rstrip("/")

    ensure_remote_install_dirs(host, settings)

    _run_external(
        [
            "rsync",
            "-aqLW",
            "--del",
            "--no-o",
            "--no-g",
            "--rsh={}".format(ssh_rsh),
            "--rsync-path=sudo rsync",
            nemesis_binary,
            f"{host}:{root}/bin/agent",
        ],
        log_line="upload nemesis binary",
        host=host,
    )

    for path, name in (
        (settings.yaml_config_location, "cluster.yaml"),
        (settings.database_config_location, "cluster_database.yaml"),
    ):
        if not path:
            continue
        _require_local_file(path)
        _run_external(
            [
                "rsync",
                "-aqLW",
                "--no-o",
                "--no-g",
                "--rsh={}".format(ssh_rsh),
                "--rsync-path=sudo rsync",
                path,
                f"{host}:{root}/{name}",
            ],
            log_line=f"upload {name}",
            host=host,
        )

    unit_file = os.path.join(app_dir, f"nemesis-agent.service.{host}")
    _require_local_file(unit_file)
    _run_external(
        [
            "rsync",
            "-aqLW",
            "--no-o",
            "--no-g",
            "--rsh={}".format(ssh_rsh),
            "--rsync-path=sudo rsync",
            unit_file,
            f"{host}:/etc/systemd/system/nemesis-agent.service",
        ],
        log_line="upload systemd unit",
        host=host,
    )

    _run_external(
        ssh_base
        + [
            host,
            "sudo systemctl daemon-reload && sudo systemctl enable nemesis-agent && sudo systemctl restart nemesis-agent",
        ],
        log_line="restart nemesis-agent (systemd)",
        host=host,
    )


def stop_agent_service(host):
    ssh_base = _ssh_base()
    _run_external(
        ssh_base + [host, "sudo systemctl stop nemesis-agent"],
        log_line="stop nemesis-agent (systemd)",
        host=host,
    )


def get_hosts_from_yaml(yaml_path):
    """
    Get list of hosts from cluster.yaml file.

    Args:
        yaml_path: Path to the cluster.yaml file

    Returns:
        List of host names
    """
    with open(yaml_path, "r") as r:
        yaml_config = load_cluster_yaml(r)
        hosts = [host.get("name") or host.get("host") for host in yaml_config.get("hosts", [])]
        if len(hosts) == 0:
            hosts = [
                host.get("name") or host.get("host")
                for host in yaml_config.get("config", {}).get("hosts", [])
            ]
        return sorted(hosts)


def install_on_hosts(hosts, settings: Settings):
    """
    Install services on hosts:
    - First host: orchestrator mode
    - Remaining hosts: agent mode
    """
    if not hosts:
        return None

    app_dir = _get_app_dir()
    orchestrator_host = hosts[0]
    agent_hosts = hosts[1:] if len(hosts) > 1 else []

    root = settings.install_root.rstrip("/")

    # Create service file for orchestrator (first host)
    with open(os.path.join(app_dir, f"nemesis-agent.service.{orchestrator_host}"), "w") as f:
        # Use the copied config location on the orchestrator host
        config_location = f"{root}/cluster.yaml" if settings.yaml_config_location else ""
        database_yaml_location = f"{root}/cluster_database.yaml" if settings.database_config_location else ""

        yaml_config_env = (
            (f"Environment=YAML_CONFIG_LOCATION={config_location}\n" if config_location else "")
            + (f"Environment=DATABASE_CONFIG_LOCATION={database_yaml_location}\n" if database_yaml_location else "")
        )

        f.write(
            f"""[Unit]
Description=Nemesis Orchestrator Service
After=network-online.target
Wants=nemesis-autoconf.service
StartLimitInterval=10
StartLimitBurst=15

[Service]
Restart=always
RestartSec=10
TimeoutStopSec=150
KillMode=mixed
Environment=NEMESIS_USER=robot-nemesis
Environment=NEMESIS_TYPE=orchestrator
Environment=APP_HOST=::
Environment=APP_PORT={settings.app_port}
Environment=MON_PORT={settings.mon_port}
Environment=NEMESIS_INSTALL_ROOT={root}
Environment=KIKIMR_LOGS_DIRECTORY={settings.kikimr_logs_directory}
{yaml_config_env}Type=simple
ExecStart={root}/bin/agent run
StandardOutput=syslog
StandardError=syslog
SyslogIdentifier=nemesis-orchestrator
SyslogFacility=daemon
SyslogLevel=err
LimitNOFILE=65536
LimitCORE=0
LimitMEMLOCK=32212254720

[Install]
WantedBy=multi-user.target
Alias=nemesis.service
"""
        )

    # Create service files for agents (remaining hosts)
    for host in agent_hosts:
        agent_settings = AgentSettings.from_orchestrator_args(settings)
        agent_settings.app_host = host

        agent_config_location = f"{root}/cluster.yaml" if settings.yaml_config_location else ""
        database_yaml_location = f"{root}/cluster_database.yaml" if settings.database_config_location else ""
        agent_yaml_env = (
            (f"Environment=YAML_CONFIG_LOCATION={agent_config_location}\n" if agent_config_location else "")
            + (f"Environment=DATABASE_CONFIG_LOCATION={database_yaml_location}\n" if database_yaml_location else "")
        )

        with open(os.path.join(app_dir, f"nemesis-agent.service.{host}"), "w") as f:
            f.write(
                f"""[Unit]
Description=Nemesis Agent Service
After=network-online.target
Wants=nemesis-autoconf.service
StartLimitInterval=10
StartLimitBurst=15

[Service]
Restart=always
RestartSec=10
TimeoutStopSec=150
KillMode=mixed
Environment=NEMESIS_USER=robot-nemesis
Environment=NEMESIS_TYPE=agent
Environment=APP_HOST=::
Environment=APP_PORT={agent_settings.app_port}
Environment=MON_PORT={agent_settings.mon_port}
Environment=NEMESIS_INSTALL_ROOT={root}
Environment=KIKIMR_LOGS_DIRECTORY={agent_settings.kikimr_logs_directory}
{agent_yaml_env}Type=simple
ExecStart={root}/bin/agent run
StandardOutput=syslog
StandardError=syslog
SyslogIdentifier=nemesis-agent
SyslogFacility=daemon
SyslogLevel=err
LimitNOFILE=65536
LimitCORE=0
LimitMEMLOCK=32212254720

[Install]
WantedBy=multi-user.target
Alias=nemesis.service
"""
            )

    # Upload binaries to all hosts — collect futures so thread exceptions are not swallowed
    with ThreadPoolExecutor(max_workers=len(hosts)) as executor:
        futures = [executor.submit(upload_binary, host, settings, app_dir) for host in hosts]
        for fut in as_completed(futures):
            fut.result()

    for host in agent_hosts + [orchestrator_host]:
        os.remove(os.path.join(app_dir, f"nemesis-agent.service.{host}"))

    return orchestrator_host


def stop_agent_services(hosts, app_port: int = 31434):
    if not hosts:
        return

    sorted_hosts = sorted(hosts)
    orchestrator_host = sorted_hosts[0]
    agent_hosts = sorted_hosts[1:]

    errors: list[str] = []
    try:
        stop_agent_service(orchestrator_host)
    except Exception as error:
        errors.append(f"{orchestrator_host}: {error}")
    if agent_hosts:
        with ThreadPoolExecutor(max_workers=max(len(agent_hosts), 1)) as executor:
            futures = {executor.submit(stop_agent_service, host): host for host in agent_hosts}
            for fut in as_completed(futures):
                host = futures[fut]
                try:
                    fut.result()
                except Exception as e:
                    errors.append(f"{host}: {e}")
                    print(f"WARNING: failed to stop agent on {host}: {e}", file=sys.stderr)

    if errors:
        raise RuntimeError(f"{len(errors)} host(s) failed to stop: {errors}")
