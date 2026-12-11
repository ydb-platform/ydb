"""Failure-model guard: keep chaos within the cluster's declared fault tolerance.

Budget per erasure mode from ``cluster.yaml`` (``static_erasure`` or ``erasure``, top level or under
``config:`` — see :func:`_find_erasure`)::

    mirror-3-dc : 1 realm fully + 1 domain in another realm
    block-4-2   : any 2 domains
    none        : 0

A fail domain is ``"<dc>/<rack>"`` by default (:func:`fail_domain_key`): rack labels repeat across
DCs, so the realm must be part of the key. With ``fail_domain_type: disk``, every configured drive is
a separate fail domain. Slot (dynamic node) kills cost no redundancy and draw from a separate budget
instead: ≤30% of slots in each pile at once (cluster-wide without bridge).

An unusable config raises :class:`FailureModelConfigError` and the orchestrator refuses to start
(``app.require_failure_model_or_die``) — there is no unguarded mode.

Unrelated to the runner-side ``scope=`` metrics argument in ``monitored_actor.py``.
"""

from __future__ import annotations

import enum
import logging
import threading
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.chaos_target import (
    ChaosTarget,
    TargetKind,
)
from ydb.tools.cfg.config_yaml import load as load_cluster_yaml

from ydb.tests.stability.nemesis.internal.orchestrator.nemesis.target_topology import (
    TargetTopology,
    fail_domain_key,
)

logger = logging.getLogger(__name__)


class FailureModelConfigError(RuntimeError):
    """``cluster.yaml`` cannot back a failure model, so the orchestrator must not start."""


class ImpactScope(enum.Enum):
    """Topology level a nemesis affects (orchestrator-side annotation)."""

    NODE = "node"
    SLOT = "slot"
    DISK = "disk"
    DATACENTER = "datacenter"
    PILE = "pile"
    UNKNOWN = "unknown"


class GuardMode(enum.Enum):
    """FULL: filtered and accounted for. BYPASS: costs no budget (tablet chaos)."""

    FULL = "full"
    BYPASS = "bypass"


# Extract-trigger / timeout base when auto_recovery_sec is unset — not a budget-release timer.
DEFAULT_RECOVERY_SEC: float = 120.0

# Share of the cluster's slots allowed down at once.
DEFAULT_SLOT_FRACTION: float = 0.3

_UNKNOWN_DC = "?"                      # host with no ``location.data_center``
_SYNTHETIC_DOMAIN_PREFIX = "__host__:"  # host with no rack in ``cluster.yaml``

# ``ydb/tools/cfg`` accepts either spelling of the erasure mode -- see the ``anyOf`` on
# CLUSTER_DETAILS_SCHEMA in ``ydb/tools/cfg/validation.py`` -- and a V2 config renames
# ``static_erasure`` to ``erasure`` (``kikimr_config.py``). Both spellings may sit at the top level
# or under ``config:``, the same two places ``hosts`` is looked up.
_ERASURE_KEYS = ("static_erasure", "erasure")


def _find_erasure(doc: dict) -> tuple[str, str | None]:
    """``(erasure mode, the key it came from)``, or ``("", None)`` when no spelling is present."""
    for root_name, root in (("", doc), ("config", doc.get("config"))):
        if not isinstance(root, dict):
            continue
        for key in _ERASURE_KEYS:
            value = root.get(key)
            if value is not None:
                return value, f"{root_name}.{key}" if root_name else key
    return "", None


def _slots_within_budget(active_slots: int, add_slots: int, max_slots: int) -> bool:
    """Slot-budget rule, shared by the guard and :class:`BudgetView`. ``max_slots<=0`` never blocks."""
    if add_slots <= 0 or max_slots <= 0:
        return True
    return active_slots + add_slots <= max_slots


@dataclass(frozen=True)
class Footprint:
    """What one fault consumes: fail-domain keys and/or slots. A tablet fault consumes neither."""

    racks: frozenset[str] = frozenset()
    slots: int = 0
    slots_by_pile: tuple[tuple[int, int], ...] = ()
    whole_piles: frozenset[int] = frozenset()

    def __bool__(self) -> bool:
        """True if this represents a real impairment (used to decide fact-based recovery)."""
        return bool(self.whole_piles or self.racks) or self.slots > 0


def _footprint_slots_fit(footprint, active, limit, pile_active, pile_limits) -> bool:
    if pile_limits is None:
        return _slots_within_budget(active, footprint.slots, limit)
    counts = dict(footprint.slots_by_pile)
    if sum(counts.values()) != footprint.slots or any(n < 0 for n in counts.values()):
        return False
    return all(p in pile_limits and pile_active.get(p, 0) + n <= pile_limits[p] for p, n in counts.items())


@dataclass(frozen=True)
class FailureTolerance:
    """Max simultaneous failures allowed by an erasure mode.

    ``max_realm_plus_domain`` (mirror-3-dc): one whole realm may be lost, plus this many
    extra domains in *other* realms combined.
    ``max_domains`` (block-4-2): total domains allowed regardless of realm.
    """

    erasure: str
    kind: str  # "realm_plus_domain" | "domains" | "none" | "unknown"
    max_extra_domains: int = 0
    max_domains: int = 0

    @classmethod
    def from_erasure(cls, erasure: str) -> "FailureTolerance":
        e = (erasure or "").strip().lower()
        if e == "mirror-3-dc":
            return cls(erasure=e, kind="realm_plus_domain", max_extra_domains=1)
        if e == "block-4-2":
            return cls(erasure=e, kind="domains", max_domains=2)
        if e == "none":
            return cls(erasure=e, kind="none")
        return cls(erasure=e or "unknown", kind="unknown")

    @property
    def guards(self) -> bool:
        """True if this tolerance can actually make veto decisions."""
        return self.kind in ("realm_plus_domain", "domains", "none")


@dataclass
class HostTopology:
    host: str
    rack: str | None
    datacenter: str | None
    bridge_pile_id: int | None = None
    drive_paths: tuple[str, ...] = ()

    @property
    def disks(self) -> int:
        return len(self.drive_paths)


class ClusterTopologyModel:
    """``cluster.yaml`` -> erasure mode + host/rack/datacenter map, or :class:`FailureModelConfigError`.

    ``rack_of`` / ``dc_of`` give the raw ``location`` labels (inventory, UI); the guard reasons in
    fail-domain keys resolved by TargetTopology for each affected resource.
    """

    def __init__(self, yaml_path: str | None = None, *, document=None, node_drives=None) -> None:
        self.yaml_path = yaml_path or ""
        self.hosts: dict[str, HostTopology] = {}
        self.pile_names: dict[int, str] = {}
        # fail-domain key ("<dc>/<rack>") -> datacenter
        self._domain_to_dc: dict[str, str | None] = {}
        self.tolerance = FailureTolerance.from_erasure("")
        # The viewer identifies static processes by node ID even when they share localhost.
        self.node_drives = node_drives or {}
        self.fail_domain_type = "disk" if self.node_drives else "rack"
        self._parse(document)

    # -- parsing ------------------------------------------------------------

    def _parse(self, document=None) -> None:
        doc = self._load_doc(self.yaml_path) if document is None else document
        erasure, erasure_key = _find_erasure(doc)
        self.tolerance = FailureTolerance.from_erasure(erasure)
        config = doc.get("config") if isinstance(doc.get("config"), dict) else {}
        fail_domain_type = doc.get("fail_domain_type", config.get("fail_domain_type"))
        if fail_domain_type is not None:
            self.fail_domain_type = str(fail_domain_type).strip().lower()
        if not self.tolerance.guards:
            if erasure_key is None:
                raise FailureModelConfigError(
                    f"{self.yaml_path}: no erasure mode found — looked for "
                    f"{' / '.join(_ERASURE_KEYS)} at the top level and under 'config:' "
                    f"(expected mirror-3-dc, block-4-2 or none)"
                )
            raise FailureModelConfigError(
                f"{self.yaml_path}: {erasure_key}={erasure!r} is not a mode the "
                f"failure model understands (expected mirror-3-dc, block-4-2 or none)"
            )

        drive_paths = {}
        if self.fail_domain_type == "disk":
            for cfg in doc.get("host_configs", config.get("host_configs")) or []:
                if not isinstance(cfg, dict) or cfg.get("host_config_id") is None:
                    raise FailureModelConfigError("Missing host_config_id for disk failure domains")
                key = str(cfg["host_config_id"])
                if key in drive_paths:
                    raise FailureModelConfigError(f"Duplicate host_config_id {key}")
                drives = cfg.get("drive")
                if not isinstance(drives, list) or any(not isinstance(d, dict) for d in drives):
                    raise FailureModelConfigError(f"Invalid drive list for host_config_id {key}")
                drive_paths[key] = tuple(d.get("path") for d in drives)

        hosts = doc.get("hosts")
        if not isinstance(hosts, list) or not hosts:
            hosts = config.get("hosts", [])
        if not isinstance(hosts, list) or not hosts:
            raise FailureModelConfigError(f"{self.yaml_path}: no 'hosts' list to build a topology from")

        bridge = doc.get("bridge_config", (doc.get("config") or {}).get("bridge_config"))
        if bridge is not None:
            piles = bridge.get("piles") if isinstance(bridge, dict) else None
            if not isinstance(piles, list) or not piles:
                raise FailureModelConfigError("bridge_config must declare piles")
            names = [p.get("name") if isinstance(p, dict) else None for p in piles]
            if any(not isinstance(n, str) or not n for n in names) or len(set(names)) != len(names):
                raise FailureModelConfigError("bridge pile names must be non-empty and unique")
            self.pile_names = dict(enumerate(names))
        pile_ids = {name: idx for idx, name in self.pile_names.items()}
        needs_realm = self.tolerance.kind == "realm_plus_domain"
        for h in hosts:
            if not isinstance(h, dict):
                raise FailureModelConfigError(f"{self.yaml_path}: host entry is not a mapping: {h!r}")
            name = h.get("name") or h.get("host")
            if not name:
                raise FailureModelConfigError(f"{self.yaml_path}: host entry without name/host: {h!r}")
            loc = h.get("location")
            if not isinstance(loc, dict):
                raise FailureModelConfigError(f"{self.yaml_path}: host {name} has no 'location' mapping")
            rack = loc.get("rack")
            dc = loc.get("data_center")
            if rack is None:
                raise FailureModelConfigError(
                    f"{self.yaml_path}: host {name} has no location.rack — the fail domain of every "
                    f"host must be known to bound chaos"
                )
            if needs_realm and dc is None:
                raise FailureModelConfigError(
                    f"{self.yaml_path}: host {name} has no location.data_center, required by "
                    f"{self.tolerance.erasure} (one realm may be sacrificed, so realms must be known)"
                )
            rack = str(rack)
            dc = str(dc) if dc is not None else None
            paths = drive_paths.get(str(h.get("host_config_id")), ())
            if self.fail_domain_type == "disk" and not self.node_drives and not paths:
                raise FailureModelConfigError(
                    f"{self.yaml_path}: host {name} has no configured drives; "
                    "fail_domain_type=disk requires host_config_id with a non-empty drive list"
                )
            if any(not isinstance(path, str) or not path for path in paths) or len(set(paths)) != len(paths):
                raise FailureModelConfigError(f"Invalid or duplicate drive paths on {name}")
            pile_id = None
            if self.pile_names:
                pile_name = loc.get("bridge_pile_name")
                if pile_name not in pile_ids:
                    raise FailureModelConfigError(f"host {name} has unknown location.bridge_pile_name: {pile_name!r}")
                pile_id = pile_ids[pile_name]
            self.hosts[name] = HostTopology(host=name, rack=rack, datacenter=dc, bridge_pile_id=pile_id, drive_paths=paths)
            self._domain_to_dc[fail_domain_key(dc, rack, pile_id)] = dc

        failure_domain_count = (
            sum(map(len, self.node_drives.values())) + sum(host.disks for host in self.hosts.values())
            if self.fail_domain_type == "disk" else len(self._domain_to_dc)
        )
        logger.info(
            "FailureModel: %s, %d host(s), %d fail domain(s) from %s",
            self.tolerance.erasure, len(self.hosts), failure_domain_count, self.yaml_path,
        )

    @staticmethod
    def _load_doc(path: str) -> dict:
        if not path:
            raise FailureModelConfigError(
                "no cluster.yaml path (set YAML_CONFIG_LOCATION); the failure-model guard needs the "
                "cluster topology to bound chaos"
            )
        if not Path(path).is_file():
            raise FailureModelConfigError(f"cluster.yaml not found at {path!r}")
        try:
            with open(path, "r", encoding="utf-8") as f:
                doc = load_cluster_yaml(f)
        except Exception as e:
            raise FailureModelConfigError(f"cannot parse {path!r}: {e}") from e
        if not isinstance(doc, dict):
            raise FailureModelConfigError(f"{path!r}: expected a YAML mapping, got {type(doc).__name__}")
        return doc

    # -- lookups ------------------------------------------------------------

    @property
    def guards(self) -> bool:
        """Always True (an unusable config raises); reported through ``snapshot()`` / the API."""
        return self.tolerance.guards and bool(self.hosts)

    def rack_of(self, host: str) -> str | None:
        """Raw ``location.rack`` label, not a fail-domain key."""
        t = self.hosts.get(host)
        return t.rack if t else None

    def dc_of(self, host: str) -> str | None:
        t = self.hosts.get(host)
        return t.datacenter if t else None

    def pile_of(self, host: str) -> int | None:
        t = self.hosts.get(host)
        return t.bridge_pile_id if t else None

    def domain_of(self, host: str) -> str | None:
        """Rack-domain key of ``host``, or None if it is not in ``cluster.yaml``."""
        t = self.hosts.get(host)
        if t is None or t.rack is None:
            return None
        return fail_domain_key(t.datacenter, t.rack, t.bridge_pile_id)

    def domains_in_dc(self, dc: str | None) -> set[str]:
        """Rack-domain keys of realm ``dc``."""
        return {d for d, ddc in self._domain_to_dc.items() if ddc == dc}

    def drives_for(self, resource) -> tuple[str, ...]:
        if self.node_drives:
            return self.node_drives[resource.node_id]
        return self.hosts[resource.host].drive_paths

    def dc_of_domain(self, domain: str) -> str | None:
        return self._domain_to_dc.get(domain)


class BudgetView:
    """Detached budget snapshot: one lock for a whole menu of candidates.

    Advisory — :meth:`FailureModelGuard.reserve` re-checks atomically before anything is injected.
    """

    __slots__ = ("impaired_racks", "impaired_slots", "touched", "whole_piles", "_is_tolerable", "_max_slots", "_pile_slots", "_pile_limits")

    def __init__(
        self,
        *,
        impaired_racks: frozenset[str],
        impaired_slots: int,
        touched: frozenset[str],
        is_tolerable,
        max_slots: int,
        pile_slots=None,
        pile_limits=None,
        whole_piles=frozenset(),
    ) -> None:
        self.impaired_racks = impaired_racks
        self.impaired_slots = impaired_slots
        self.touched = touched
        self.whole_piles = whole_piles
        self._is_tolerable = is_tolerable
        self._max_slots = max_slots
        self._pile_slots = dict(pile_slots or {})
        self._pile_limits = None if pile_limits is None else dict(pile_limits)

    def fits(self, footprint: Footprint) -> bool:
        if self.whole_piles:
            return False
        if footprint.whole_piles:
            return (len(footprint.whole_piles) == 1 and self._pile_limits is not None
                    and len(self._pile_limits) >= 2 and footprint.whole_piles.issubset(self._pile_limits)
                    and not self.touched and not self.impaired_racks and not self.impaired_slots)
        return self._is_tolerable(
            set(self.impaired_racks) | set(footprint.racks)
        ) and _footprint_slots_fit(footprint, self.impaired_slots, self._max_slots, self._pile_slots, self._pile_limits)

    def account(self, key: str, footprint: Footprint) -> None:
        """Simulate a reservation in this detached view while filtering a batch."""
        self.touched |= {key}
        self.whole_piles |= footprint.whole_piles
        self.impaired_racks |= footprint.racks
        self.impaired_slots += footprint.slots
        for pile, count in footprint.slots_by_pile:
            self._pile_slots[pile] = self._pile_slots.get(pile, 0) + count


@dataclass
class _Impairment:
    """One recorded fault; held until release / record_extract (no timer expiry)."""

    execution_id: str
    footprint: Footprint
    identity_key: str
    identity_keys: frozenset[str] = frozenset()


class FailureModelGuard:
    """Impaired fail domains + slots. Lease API (reserve/release) or plan-then-record; no timer expiry."""

    def __init__(
        self,
        topology: ClusterTopologyModel,
        *,
        total_slots: int = 0,
        inventory=None,
        slot_fraction: float = DEFAULT_SLOT_FRACTION,
        metrics=None,
    ) -> None:
        self._topology = topology
        self._lock = threading.Lock()
        self._impairments: list[_Impairment] = []
        self._metrics = metrics
        self._placement = TargetTopology(
            topology,
            nodes=inventory.nodes.values() if inventory is not None else (),
            slots=inventory.slots.values() if inventory is not None else (),
        )
        self._pile_totals = {p: self._placement.slots_per_pile.get(p, 0) for p in topology.pile_names}
        if topology.pile_names and total_slots and inventory is None:
            raise FailureModelConfigError("Bridge slot budgets require per-slot inventory")
        self._pile_limits = {
            p: max(1, int(n * float(slot_fraction))) if n else 0 for p, n in self._pile_totals.items()
        } if topology.pile_names else None
        slots = sum(self._pile_totals.values()) if topology.pile_names else max(0, int(total_slots))
        self._total_slots = slots
        # ≥1 on small clusters; 0 (unknown) never blocks.
        self._max_slots = (sum(self._pile_limits.values()) if self._pile_limits is not None
                           else (max(1, int(slots * float(slot_fraction))) if slots else 0))

    @property
    def enabled(self) -> bool:
        """Always True — an unusable topology raises at construction. Reported in :meth:`snapshot`."""
        return self._topology.guards

    def reconfigure(self, replacement):
        """Replace budget placement only after all leases have recovered."""
        with self._lock:
            if self._impairments:
                raise RuntimeError("Cannot refresh topology with active leases")
            for name in ("_topology", "_placement", "_pile_totals", "_pile_limits", "_total_slots", "_max_slots"):
                setattr(self, name, getattr(replacement, name))
            if self._metrics:
                self._metrics.sync_budget_gauges(replacement.snapshot())

    def set_metrics(self, metrics) -> None:
        """Attach orchestrator metrics emitter (late bind from app init)."""
        self._metrics = metrics

    # -- failure-domain resolution ------------------------------------------

    @staticmethod
    def _is_slot(target: ChaosTarget, scope: ImpactScope) -> bool:
        return scope is ImpactScope.SLOT or target.kind is TargetKind.SLOT

    def _realm_of_domain(self, domain: str) -> str | None:
        if domain.startswith(_SYNTHETIC_DOMAIN_PREFIX):
            dc = domain[len(_SYNTHETIC_DOMAIN_PREFIX):].split("/", 1)[0]
            return None if dc == _UNKNOWN_DC else dc
        return self._placement.domain_to_dc.get(domain)

    def footprint_for(self, target: ChaosTarget, scope: ImpactScope) -> Footprint:
        racks, counts = self._placement.resolve(target, scope.value)
        return Footprint(
            whole_piles=frozenset({int(target.group_id)}) if target.kind is TargetKind.PILE else frozenset(),
            racks=racks,
            slots=sum(n for _, n in counts),
            slots_by_pile=counts if self._pile_limits is not None else (),
        )

    # -- impairment bookkeeping (call under _lock) --------------------------

    def _active_racks(self) -> set[str]:
        active: set[str] = set()
        for imp in self._impairments:
            if not imp.footprint.whole_piles:
                active |= imp.footprint.racks
        return active

    def _active_slots(self) -> int:
        return sum(imp.footprint.slots for imp in self._impairments if not imp.footprint.whole_piles)

    def _active_slots_by_pile(self) -> dict[int, int]:
        counts = {}
        for imp in self._impairments:
            if imp.footprint.whole_piles:
                continue
            for pile, count in imp.footprint.slots_by_pile:
                counts[pile] = counts.get(pile, 0) + count
        return counts

    def _whole_piles(self):
        return frozenset(p for imp in self._impairments for p in imp.footprint.whole_piles)

    def _touched_keys(self) -> set[str]:
        return {key for imp in self._impairments for key in (imp.identity_keys | {imp.identity_key})}

    # -- tolerance check ----------------------------------------------------

    def _is_tolerable(self, impaired_racks: set[str]) -> bool:
        if self._topology.pile_names:
            by_pile = {}
            for domain in impaired_racks:
                pile = self._placement.domain_to_pile.get(domain)
                if pile not in self._topology.pile_names:
                    return False
                by_pile.setdefault(pile, set()).add(domain)
            return all(self._pile_is_tolerable(domains) for domains in by_pile.values())
        return self._pile_is_tolerable(impaired_racks)

    def _pile_is_tolerable(self, impaired_racks: set[str]) -> bool:
        tol = self._topology.tolerance
        n = len(impaired_racks)
        if tol.kind == "none":
            return n == 0
        if tol.kind == "domains":
            return n <= tol.max_domains
        if tol.kind == "realm_plus_domain":
            # One realm may be lost entirely, plus max_extra_domains elsewhere.
            by_dc: dict[str | None, int] = {}
            for domain in impaired_racks:
                realm = self._realm_of_domain(domain)
                by_dc[realm] = by_dc.get(realm, 0) + 1
            if not by_dc:
                return True
            sacrificial = max(by_dc.values())  # the realm we allow to fail fully
            remaining = n - sacrificial
            return remaining <= tol.max_extra_domains
        return True  # unreachable: unknown modes never get past parsing

    # -- public API ---------------------------------------------------------

    def filter_safe(
        self,
        candidates: Iterable[ChaosTarget],
        scope: ImpactScope,
        *,
        jointly: bool = True,
    ) -> list[ChaosTarget]:
        """Safe subset of ``candidates`` against the current fail-domain budget.

        Skips already-impaired identities and checks storage and slot budgets in every pile.
        :meth:`reserve` re-checks atomically before dispatch.

        ``jointly=True`` (default): each admission narrows the budget for the next — a maximal
        packing in candidate order (first hosts win). Use when a planner may act on several
        returned targets in one step.

        ``jointly=False``: each candidate is checked only against the current impairments — for
        single-inject ticks that then ``random.choice`` among the result.
        """
        safe: list[ChaosTarget] = []
        view = self.budget_view()
        for target in candidates:
            key = target.identity_key()
            if key in view.touched:
                continue
            fp = self.footprint_for(target, scope)
            if view.fits(fp):
                safe.append(target)
                if jointly:
                    view.account(key, fp)
        return safe

    # -- lease-based budget API ---------------------------------------------

    def _snapshot_unlocked(self) -> dict:
        active = sorted(self._active_racks())
        result = {
            "enabled": self.enabled,
            "erasure": self._topology.tolerance.erasure,
            "fail_domain_type": self._topology.fail_domain_type,
            "impaired_racks": active,
            "impaired_slots": self._active_slots(),
            "total_slots": self._total_slots,
            "max_slots": self._max_slots,
            "tracked_executions": len(self._impairments),
        }
        if self._pile_limits is not None:
            result["max_pile_faults"] = 1
            result["impaired_piles"] = sorted(self._whole_piles())
            counts = self._active_slots_by_pile()
            result["piles"] = {
                str(pile): {
                    "name": name,
                    "erasure": self._topology.tolerance.erasure,
                    "impaired_racks": [d for d in active if self._placement.domain_to_pile.get(d) == pile],
                    "impaired_slots": counts.get(pile, 0),
                    "total_slots": self._pile_totals[pile],
                    "max_slots": self._pile_limits[pile],
                }
                for pile, name in self._topology.pile_names.items()
            }
        return result

    def reserve(
        self,
        footprint: Footprint,
        identity_key: str | None = None,
        *,
        identity_keys: Iterable[str] = (),
        target: ChaosTarget | None = None,
        nemesis_type: str | None = None,
        source: str | None = None,
    ) -> str | None:
        """Claim ``footprint``; return lease id or None. Held until :meth:`release`."""
        keys = frozenset(identity_keys) | ({identity_key} if identity_key else set())
        metrics = self._metrics
        with self._lock:
            view = self._budget_view_unlocked()
            if keys & view.touched or not view.fits(footprint):
                snap = self._snapshot_unlocked() if metrics is not None else None
                rejected = True
                lease_id = None
                key = identity_key
            else:
                rejected = False
                lease_id = uuid.uuid4().hex
                key = identity_key or f"lease:{lease_id}"
                self._impairments.append(
                    _Impairment(
                        execution_id=lease_id,
                        footprint=footprint,
                        identity_key=key,
                        identity_keys=keys,
                    )
                )
                snap = self._snapshot_unlocked() if metrics is not None else None
        if metrics is None:
            return lease_id
        if rejected:
            metrics.budget_acquire_rejected(
                footprint=footprint,
                identity_key=key,
                budget_after=snap,
                target=target,
                nemesis_type=nemesis_type,
                source=source,
            )
            return None
        metrics.budget_acquired(
            lease_id=lease_id,
            footprint=footprint,
            identity_key=key,
            budget_after=snap,
            target=target,
            nemesis_type=nemesis_type,
            source=source,
        )
        return lease_id

    def budget_view(self) -> BudgetView:
        """Snapshot both budgets and the impaired identities under one lock."""
        with self._lock:
            return self._budget_view_unlocked()

    def _budget_view_unlocked(self):
        return BudgetView(
            impaired_racks=frozenset(self._active_racks()),
            impaired_slots=self._active_slots(),
            whole_piles=self._whole_piles(),
            touched=frozenset(self._touched_keys()),
            is_tolerable=self._is_tolerable,
            max_slots=self._max_slots,
            pile_slots=self._active_slots_by_pile(),
            pile_limits=self._pile_limits,
        )

    def release(
        self,
        lease_id: str | None,
        *,
        reason: str = "released",
        target: ChaosTarget | None = None,
        nemesis_type: str | None = None,
        source: str | None = None,
    ) -> bool:
        if not lease_id:
            return False
        metrics = self._metrics
        removed: _Impairment | None = None
        with self._lock:
            kept: list[_Impairment] = []
            for imp in self._impairments:
                if imp.execution_id == lease_id and removed is None:
                    removed = imp
                    continue
                kept.append(imp)
            self._impairments = kept
            snap = self._snapshot_unlocked() if (metrics is not None and removed is not None) else None
        if removed is None:
            return False
        if metrics is not None:
            metrics.budget_released(
                lease_id=lease_id,
                footprint=removed.footprint,
                identity_key=removed.identity_key,
                budget_after=snap,
                reason=reason,
                target=target,
                nemesis_type=nemesis_type,
                source=source,
            )
        return True

    def record_inject(
        self,
        execution_id: str,
        target: ChaosTarget | str,
        scope: ImpactScope,
        *,
        nemesis_type: str | None = None,
        source: str | None = None,
    ) -> None:
        """Account for an already-dispatched fault; held until extract / probe release."""
        chaos_target = (
            target if isinstance(target, ChaosTarget) else ChaosTarget.for_host(str(target))
        )
        footprint = self.footprint_for(chaos_target, scope)
        if not footprint:
            return
        metrics = self._metrics
        identity = chaos_target.identity_key()
        with self._lock:
            self._impairments = [
                imp for imp in self._impairments if imp.execution_id != execution_id
            ]
            self._impairments.append(
                _Impairment(
                    execution_id=execution_id,
                    footprint=footprint,
                    identity_key=identity,
                )
            )
            snap = self._snapshot_unlocked() if metrics is not None else None
        if metrics is not None:
            metrics.budget_acquired(
                lease_id=execution_id,
                footprint=footprint,
                identity_key=identity,
                budget_after=snap,
                target=chaos_target,
                nemesis_type=nemesis_type,
                source=source,
            )

    def record_extract(
        self,
        execution_id: str,
        target: ChaosTarget | str,
        scope: ImpactScope,
        *,
        reason: str = "extract",
        nemesis_type: str | None = None,
        source: str | None = None,
    ) -> None:
        """Drop impairment by ``execution_id``, else by identity."""
        chaos_target = (
            target if isinstance(target, ChaosTarget) else ChaosTarget.for_host(str(target))
        )
        metrics = self._metrics
        removed: _Impairment | None = None
        with self._lock:
            before = list(self._impairments)
            self._impairments = [
                imp for imp in self._impairments if imp.execution_id != execution_id
            ]
            if len(self._impairments) == len(before):
                # Identity fallback: one domain can hold unrelated impairments.
                key = chaos_target.identity_key()
                kept: list[_Impairment] = []
                for imp in self._impairments:
                    if removed is None and imp.identity_key == key:
                        removed = imp
                        continue
                    kept.append(imp)
                self._impairments = kept
            else:
                for imp in before:
                    if imp.execution_id == execution_id:
                        removed = imp
                        break
            snap = self._snapshot_unlocked() if (metrics is not None and removed is not None) else None
        if removed is not None and metrics is not None:
            metrics.budget_released(
                lease_id=removed.execution_id,
                footprint=removed.footprint,
                identity_key=removed.identity_key,
                budget_after=snap,
                reason=reason,
                target=chaos_target,
                nemesis_type=nemesis_type,
                source=source,
            )

    def snapshot(self) -> dict:
        with self._lock:
            return self._snapshot_unlocked()


__all__ = [
    "ImpactScope",
    "GuardMode",
    "Footprint",
    "BudgetView",
    "FailureModelConfigError",
    "fail_domain_key",
    "FailureTolerance",
    "HostTopology",
    "ClusterTopologyModel",
    "FailureModelGuard",
    "DEFAULT_RECOVERY_SEC",
    "DEFAULT_SLOT_FRACTION",
]
