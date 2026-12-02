"""CPU / NUMA topology discovery and whole-core allocation.

The scheduler's allocation unit is a *whole physical core* inside one NUMA
node.  A physical core is only considered allocatable when **every online
logical CPU belonging to that core is present in the service process's
*current* affinity mask** (``os.sched_getaffinity``).  The mask is re-read on
every scheduler scan and immediately before opening a job's start gate, so an
operator narrowing the service with ``taskset -cp <mask> <pid>`` after startup
takes effect immediately:

* cores that can no longer be assembled from the live mask are removed from
  the eligible pool and reported in ``ineligible_cores``;
* cores held by an already-running job stay *occupied* until that job's child
  has exited and been reaped and the lease released -- even if the core is
  removed from the mask and later added back;
* a job whose freshly leased cores fail the pre-GO mask re-check aborts that
  launch attempt, is reaped/released and is then re-dispatched as the *same*
  job against the current mask.

The sysfs reading / parsing helpers are pure-ish and accept a synthetic
``sys_root`` so the rules can be unit tested without touching the real
machine topology.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

DEFAULT_SYS_ROOT = Path("/sys")


def parse_cpu_list(text: str | bytes | None) -> set[int]:
    """Parse a kernel CPU list such as ``0-1,3,5-7`` into a set of ints."""
    if text is None:
        return set()
    if isinstance(text, bytes):
        text = text.decode("ascii", errors="replace")
    cpus: set[int] = set()
    for chunk in text.strip().split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        if "-" in chunk:
            lo_s, hi_s = chunk.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
            if lo > hi:
                lo, hi = hi, lo
            cpus.update(range(lo, hi + 1))
        else:
            cpus.add(int(chunk))
    return cpus


def _read(path: Path) -> str | None:
    try:
        return path.read_text(encoding="ascii", errors="replace")
    except (OSError, ValueError):
        return None


@dataclass(frozen=True)
class PhysicalCore:
    """One physical core (the scheduling unit)."""

    numa_node: int
    package_id: int
    core_id: int
    logical_cpus: tuple[int, ...]

    @property
    def key(self) -> tuple[int, int, int]:
        return (self.numa_node, self.package_id, self.core_id)

    def to_dict(self) -> dict:
        return {
            "numa_node": self.numa_node,
            "package_id": self.package_id,
            "core_id": self.core_id,
            "logical_cpus": list(self.logical_cpus),
        }


@dataclass
class Topology:
    online_cpus: frozenset[int]
    affinity_cpus: frozenset[int]
    # numa node id -> every physical core discovered on that node
    nodes: dict[int, list[PhysicalCore]] = field(default_factory=dict)
    # numa node id -> cores that satisfy the full-sibling-in-mask rule
    # (this is the eligibility under the mask captured at discovery time;
    #  the live allocator recomputes it on every mask refresh).
    eligible: dict[int, list[PhysicalCore]] = field(default_factory=dict)
    ineligible: list[dict] = field(default_factory=list)

    @property
    def eligible_core_total(self) -> int:
        return sum(len(cores) for cores in self.eligible.values())

    def max_eligible_per_node(self) -> int:
        return max((len(c) for c in self.eligible.values()), default=0)

    def bound_summary(self) -> dict:
        return {
            "online_cpus": sorted(self.online_cpus),
            "service_affinity_cpus": sorted(self.affinity_cpus),
            "numa_nodes": [
                {
                    "numa_node": node,
                    "physical_cores": len(self.nodes.get(node, [])),
                    "eligible_whole_cores": len(self.eligible.get(node, [])),
                    "cores": [c.to_dict() for c in self.nodes.get(node, [])],
                }
                for node in sorted(self.nodes)
            ],
            "ineligible_cores": self.ineligible,
        }


def evaluate_eligibility(
    nodes: dict[int, list[PhysicalCore]],
    online_cpus: frozenset[int] | set[int],
    affinity: frozenset[int] | set[int],
) -> tuple[dict[int, list[PhysicalCore]], list[dict]]:
    """Classify every discovered core against ``affinity``.

    A core is eligible iff all of its online sibling logical CPUs are present
    in the given affinity mask.  Pure function: the same physical topology can
    be re-evaluated against a new mask at any time.
    """
    online = frozenset(online_cpus)
    mask = frozenset(affinity)
    eligible: dict[int, list[PhysicalCore]] = {}
    ineligible: list[dict] = []

    for node, node_cores in sorted(nodes.items()):
        for core in sorted(node_cores, key=lambda c: c.key):
            missing_online = [c for c in core.logical_cpus if c not in online]
            missing_mask = [c for c in core.logical_cpus if c not in mask]
            if not missing_online and not missing_mask:
                eligible.setdefault(node, []).append(core)
            else:
                reasons = []
                if missing_online:
                    reasons.append(f"离线逻辑CPU {missing_online}")
                if missing_mask:
                    reasons.append(
                        f"同核兄弟线程 {missing_mask} 不在服务进程当前亲和掩码 "
                        f"{sorted(mask)} 内（taskset/cpuset 缩窄后该整核不可派工）"
                    )
                ineligible.append(
                    {
                        **core.to_dict(),
                        "reason": "; ".join(reasons),
                    }
                )
        eligible.setdefault(node, []).sort(
            key=lambda c: (c.core_id, c.logical_cpus)
        )

    return eligible, ineligible


def discover_topology(
    sys_root: Path | str = DEFAULT_SYS_ROOT,
    affinity_cpus: Iterable[int] | None = None,
) -> Topology:
    """Discover topology from ``sys_root`` (normally ``/sys``).

    ``affinity_cpus`` defaults to the calling process's current affinity mask.
    The returned ``eligible``/``ineligible`` reflect that initial mask; the
    :class:`CoreAllocator` can re-evaluate against later masks via
    :meth:`CoreAllocator.refresh_mask`.
    """
    root = Path(sys_root)
    cpu_root = root / "devices" / "system" / "cpu"
    node_root = root / "devices" / "system" / "node"

    online = parse_cpu_list(_read(cpu_root / "online"))
    if not online:  # pragma: no cover - fallback for weird environments
        online = set(range(os.cpu_count() or 1))

    if affinity_cpus is None:
        try:
            affinity = frozenset(os.sched_getaffinity(0))
        except (AttributeError, OSError):  # pragma: no cover - non-Linux
            affinity = frozenset(online)
    else:
        affinity = frozenset(affinity_cpus)

    # --- map logical CPU -> NUMA node via node/nodeN/cpulist ---
    cpu_to_node: dict[int, int] = {}
    node_dirs: list[Path] = []
    if node_root.is_dir():
        node_dirs = sorted(
            p for p in node_root.glob("node[0-9]*") if p.is_dir()
        )
    for ndir in node_dirs:
        try:
            node_id = int(ndir.name[4:])
        except ValueError:
            continue
        cpus = parse_cpu_list(_read(ndir / "cpulist"))
        for cpu in cpus:
            cpu_to_node[cpu] = node_id
    for cpu in online:
        cpu_to_node.setdefault(cpu, 0)

    # --- group logical CPUs into physical cores ---
    cores_by_key: dict[tuple[int, int, int], PhysicalCore] = {}
    for cpu in sorted(online):
        topo_dir = cpu_root / f"cpu{cpu}" / "topology"
        pkg_s = _read(topo_dir / "physical_package_id")
        core_s = _read(topo_dir / "core_id")
        sib_s = _read(topo_dir / "thread_siblings_list")

        package_id = int(pkg_s.strip()) if pkg_s and pkg_s.strip().lstrip("-").isdigit() else 0
        core_id = int(core_s.strip()) if core_s and core_s.strip().lstrip("-").isdigit() else cpu
        siblings = parse_cpu_list(sib_s)
        if not siblings:
            # No topology file (e.g. synthetic/minimal sysfs): treat the CPU
            # itself as a one-thread core.
            siblings = {cpu}
        # Canonical member set is the kernel's thread_siblings_list, restricted
        # to online CPUs (the kernel list already only contains present ones).
        members = tuple(sorted(siblings & online)) or (cpu,)
        numa_node = cpu_to_node.get(cpu, 0)
        key = (numa_node, package_id, core_id)
        if key not in cores_by_key:
            cores_by_key[key] = PhysicalCore(
                numa_node=numa_node,
                package_id=package_id,
                core_id=core_id,
                logical_cpus=members,
            )

    nodes: dict[int, list[PhysicalCore]] = {}
    for core in cores_by_key.values():
        nodes.setdefault(core.numa_node, []).append(core)
    for node_cores in nodes.values():
        node_cores.sort(key=lambda c: (c.core_id, c.logical_cpus))

    # Every NUMA node that has CPUs gets an entry even if sysfs node dirs miss.
    for node in sorted(set(cpu_to_node.values())):
        nodes.setdefault(node, [])

    topo = Topology(
        online_cpus=frozenset(online),
        affinity_cpus=frozenset(affinity),
        nodes=nodes,
    )
    topo.eligible, topo.ineligible = evaluate_eligibility(
        nodes, topo.online_cpus, topo.affinity_cpus
    )
    return topo


@dataclass
class CoreLease:
    """A reservation of whole cores for one job."""

    job_id: str
    numa_node: int
    cores: list[PhysicalCore]
    released: bool = False

    @property
    def cpus(self) -> list[int]:
        out: list[int] = []
        for core in self.cores:
            out.extend(core.logical_cpus)
        return sorted(set(out))

    def to_dict(self) -> dict:
        return {
            "numa_node": self.numa_node,
            "cores": [c.to_dict() for c in self.cores],
            "bound_cpus": self.cpus,
        }


class CoreAllocator:
    """Tracks whole-core leases per NUMA node against the *live* mask.

    Eligibility is recomputed by :meth:`refresh_mask` whenever the service
    process affinity may have changed (scheduler scan / pre-GO check /
    topology query).  Occupancy, however, is independent of the mask: a core
    reserved by a job stays in :attr:`occupied` until
    :meth:`release` is called after that job's child has exited and been
    reaped.  Therefore a held core is never handed to another job even if the
    mask drops it and later restores it.

    All state is mutated from the single asyncio event-loop thread, so no
    locking is needed.
    """

    def __init__(self, topology: Topology):
        self.topology = topology
        self.affinity: frozenset[int] = frozenset(topology.affinity_cpus)
        # Every discovered physical core, indexed by its stable key.
        self.all_cores: dict[tuple[int, int, int], PhysicalCore] = {
            c.key: c for cores in topology.nodes.values() for c in cores
        }
        self.node_ids: list[int] = sorted(topology.nodes)
        # Eligibility under the current mask (recomputed by refresh_mask).
        self.eligible: dict[int, list[PhysicalCore]] = {
            node: list(cores) for node, cores in topology.eligible.items()
        }
        self.ineligible: list[dict] = list(topology.ineligible)
        # Core keys currently reserved by an active job lease.
        self.occupied: set[tuple[int, int, int]] = set()
        self.held_by_job: dict[str, CoreLease] = {}
        self.last_mask_change: dict | None = None

    @property
    def eligible_total(self) -> int:
        return sum(len(cores) for cores in self.eligible.values())

    def refresh_mask(self, affinity_cpus: Iterable[int]) -> dict:
        """Re-evaluate whole-core eligibility against a new current mask.

        Occupied leases are untouched.  Returns a small change summary used
        in job events / logs.
        """
        affinity = frozenset(affinity_cpus)
        previous_keys = {
            c.key for cores in self.eligible.values() for c in cores
        }
        eligible, ineligible = evaluate_eligibility(
            self.topology.nodes, self.topology.online_cpus, affinity
        )
        new_keys = {c.key for cores in eligible.values() for c in cores}

        self.affinity = affinity
        self.eligible = eligible
        self.ineligible = ineligible
        change = {
            "affinity": sorted(affinity),
            "eligible_counts": {
                node: len(eligible.get(node, [])) for node in self.node_ids
            },
            "became_eligible": sorted(new_keys - previous_keys),
            "became_ineligible": sorted(previous_keys - new_keys),
            "occupied_keys": sorted(self.occupied),
        }
        self.last_mask_change = change
        return change

    def _free_cores(self, node: int) -> list[PhysicalCore]:
        """Currently eligible cores on ``node`` that no job holds."""
        return [
            core
            for core in self.eligible.get(node, [])
            if core.key not in self.occupied
        ]

    def free_core_count(self, node: int) -> int:
        return len(self._free_cores(node))

    def free_snapshot(self) -> dict[int, list[dict]]:
        return {
            node: [core.to_dict() for core in self._free_cores(node)]
            for node in self.node_ids
        }

    def capacity_exists(self, physical_cores: int) -> bool:
        """True if some NUMA node can currently assemble that many whole
        cores under the live mask (capacity, regardless of occupancy)."""
        return any(len(cores) >= physical_cores for cores in self.eligible.values())

    def capacity_report(self, physical_cores: int) -> str:
        counts = {
            node: len(self.eligible.get(node, [])) for node in self.node_ids
        }
        return (
            f"请求 {physical_cores} 个物理整核，但按服务进程当前亲和掩码 "
            f"{sorted(self.affinity)} 重新核对后，各 NUMA 节点可凑出的整核数为 "
            f"{counts}；没有任何同一 NUMA 节点能提供 {physical_cores} 个全部满足"
            f"『同核的全部在线逻辑 CPU 均在当前亲和掩码内』的整核"
        )

    def lease_is_current(self, lease: CoreLease) -> bool:
        """True iff every leased core is still a valid whole core under the
        current mask (all online siblings present)."""
        for core in lease.cores:
            if any(cpu not in self.affinity for cpu in core.logical_cpus):
                return False
            if any(cpu not in self.topology.online_cpus for cpu in core.logical_cpus):
                return False
        return True

    def allocate(self, job_id: str, physical_cores: int) -> CoreLease | None:
        """Reserve ``physical_cores`` free whole cores on one NUMA node.

        Returns ``None`` when no single node currently has enough *free*
        eligible cores (the job should stay queued).  Uses best-fit among
        fitting nodes (fewest currently-free cores that still fit, tie broken
        by NUMA id) and deterministic core ordering.
        """
        candidates: list[tuple[int, int]] = []
        for node in self.node_ids:
            free_count = len(self._free_cores(node))
            if free_count >= physical_cores:
                candidates.append((free_count, node))
        if not candidates:
            return None
        _, node = min(candidates, key=lambda item: (item[0], item[1]))
        chosen = sorted(self._free_cores(node), key=lambda core: core.key)[
            :physical_cores
        ]
        for core in chosen:
            self.occupied.add(core.key)
        lease = CoreLease(job_id=job_id, numa_node=node, cores=chosen)
        self.held_by_job[job_id] = lease
        return lease

    def release(self, lease: CoreLease) -> None:
        """Return a lease's cores to the available pool.

        Must be called only after the benchmark child has exited and been
        reaped.  Availability is then computed from the *current* mask, so a
        core that is still outside the mask is not re-offered until the mask
        covers its full sibling set again.
        """
        if lease.released:
            return
        lease.released = True
        for core in lease.cores:
            self.occupied.discard(core.key)
        self.held_by_job.pop(lease.job_id, None)
