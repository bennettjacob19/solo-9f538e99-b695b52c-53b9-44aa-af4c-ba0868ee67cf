"""Job lifecycle management and whole-core scheduling.

Concurrency model
-----------------
Everything runs in one asyncio event loop (uvicorn runs a single worker).
Core allocation / queue mutation are synchronous sections, so the scheduler
and HTTP handlers never race inside an allocation.  Each job owns one
benchmark child process (spawned in its own process group) and a runner task
that drives:

    queued -> starting (cores reserved, child spawned, affinity bound and
             verified, start gate closed) -> running (GO sent)
          -> succeeded | failed | cancelled

Invariants enforced here:

* The affinity mask is read live (``os.sched_getaffinity(0)``) on every
  scheduler scan, every ``/topology`` query and immediately before opening a
  job's start gate.  Whole-core eligibility is therefore always evaluated
  against the *current* mask; a runtime ``taskset`` narrowing is honored.
* A job is only ever assigned whole cores from ONE NUMA node, and only cores
  whose full sibling set lies inside the current service affinity mask.
* If the pre-GO mask re-check finds the leased cores no longer eligible, the
  launch attempt is aborted (the gate is never opened), the child process
  group is killed and the direct child is waited/reaped, the attempt lease is
  released, and the SAME job is re-queued for a fresh dispatch against the
  current mask.  If no node can assemble the requested whole cores under the
  current mask, the job settles ``failed`` with an explicit reason; if a node
  has capacity but not enough free cores, it keeps queueing.
* A job that has already passed the gate runs to completion even if the mask
  changes afterwards.  Its cores stay occupied until the child exits and is
  reaped; cores removed from the mask and later restored are not reusable
  before that release.
* The benchmark is told to start (``GO``) only after ``sched_setaffinity``
  succeeded and was read back equal to the requested mask, after a final
  cancellation check AND after the final mask re-validation.
* Cancellation accepted while ``starting`` sets a flag/event; the gate is
  never opened afterwards (the startup delay loop and the post-bind checkpoint
  both observe it).
* Cores stay reserved until the child has been signalled (SIGTERM then
  SIGKILL), exited and been reaped via ``proc.wait()``.  Only then is the
  lease returned to the allocator and the scheduler woken.
* The queue is scanned in submission order but *any* job that currently fits
  the free cores is dispatched; a head job that cannot fit does not block
  smaller jobs behind it.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import settings
from .models import JobOut
from .topology import CoreLease, CoreAllocator, Topology, discover_topology

logger = logging.getLogger("cpu_sched.manager")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TERMINAL_STATES = {"succeeded", "cancelled", "failed"}

# Outcomes of one launch attempt (_execute_job).  "completed" means the attempt
# reached a normal terminal/cancel path (the runner finally reaps/releases and
# settles as usual).  "mask_revoked" means the pre-GO mask re-check failed:
# the attempt must be torn down and the same job re-dispatched.
OUTCOME_COMPLETED = "completed"
OUTCOME_MASK_REVOKED = "mask_revoked"


class BindError(RuntimeError):
    """Raised when spawning or affinity-binding the benchmark child fails."""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


@dataclass
class Job:
    id: str
    duration_seconds: float
    physical_cores: int
    name: str | None = None
    state: str = "queued"
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    cancel_requested: bool = False
    lease: CoreLease | None = None
    proc: asyncio.subprocess.Process | None = None
    pid: int | None = None
    ops_per_second: float | None = None
    total_operations: int | None = None
    elapsed_seconds: float | None = None
    result: dict[str, Any] | None = None
    failure_reason: str | None = None
    created_at: str = field(default_factory=_now_iso)
    started_at: str | None = None
    finished_at: str | None = None
    events: list[dict[str, Any]] = field(default_factory=list)

    def add_event(self, event: str, detail: dict[str, Any] | None = None) -> None:
        self.events.append({"ts": time.time(), "event": event, "detail": detail or {}})
        logger.info("job=%s %s %s", self.id, event, detail or "")


class JobManager:
    def __init__(
        self,
        topology: Topology | None = None,
        mask_provider: Any | None = None,
        startup_gate_delay_seconds: float | None = None,
    ) -> None:
        self.topology = topology or discover_topology()
        self.allocator = CoreAllocator(self.topology)
        # How the live service affinity mask is obtained.  Production reads
        # this process's mask; tests inject a mutable provider to simulate a
        # runtime taskset/cpuset change without touching the real process mask.
        if mask_provider is not None:
            self._mask_provider = mask_provider
        elif topology is None:
            self._mask_provider = lambda: frozenset(os.sched_getaffinity(0))
        else:
            # A synthetic/stated topology keeps its declared mask unless the
            # caller supplies a dynamic provider (hermetic unit tests).
            self._mask_provider = lambda: frozenset(self.topology.affinity_cpus)
        self._gate_delay_override = startup_gate_delay_seconds
        self._jobs: dict[str, Job] = {}
        self._queue: list[str] = []
        self._wake = asyncio.Event()
        self._scheduler_task: asyncio.Task | None = None
        self._runner_tasks: set[asyncio.Task] = set()
        self._closing = False

    # ------------------------------------------------------------------ mask
    def refresh_current_mask(self) -> dict[str, Any]:
        """Re-read the service process affinity and re-evaluate whole-core
        eligibility.  Safe to call from the event-loop thread only (all
        scheduler state lives there)."""
        try:
            mask = self._mask_provider()
        except OSError:
            logger.exception("读取服务进程当前亲和掩码失败，沿用上次掩码")
            return self.allocator.last_mask_change or {}
        change = self.allocator.refresh_mask(mask)
        self.topology.affinity_cpus = self.allocator.affinity
        if change.get("became_ineligible") or change.get("became_eligible"):
            logger.info(
                "affinity mask changed: mask=%s counts=%s became_ineligible=%s "
                "became_eligible=%s occupied=%s",
                change["affinity"],
                change["eligible_counts"],
                change["became_ineligible"],
                change["became_eligible"],
                change["occupied_keys"],
            )
        return change

    # ------------------------------------------------------------------ lifespan
    async def start(self) -> None:
        self._scheduler_task = asyncio.create_task(self._scheduler_loop(), name="scheduler")
        logger.info(
            "scheduler started: online=%s affinity=%s eligible_whole_cores=%d nodes=%s",
            sorted(self.topology.online_cpus),
            sorted(self.topology.affinity_cpus),
            self.topology.eligible_core_total,
            {n: len(c) for n, c in self.topology.eligible.items()},
        )

    async def aclose(self) -> None:
        self._closing = True
        self._wake.set()
        if self._scheduler_task is not None:
            self._scheduler_task.cancel()
            try:
                await self._scheduler_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        for job in self._jobs.values():
            if job.state not in TERMINAL_STATES:
                job.cancel_requested = True
                job.cancel_event.set()
        if self._runner_tasks:
            await asyncio.wait_for(
                asyncio.gather(*list(self._runner_tasks), return_exceptions=True),
                timeout=max(15.0, settings.cancel_grace_seconds + 10.0),
            )

    # ------------------------------------------------------------------ queries
    def get(self, job_id: str) -> Job:
        try:
            return self._jobs[job_id]
        except KeyError as exc:
            raise KeyError(job_id) from exc

    def list_jobs(self) -> list[Job]:
        return [self._jobs[jid] for jid in reversed(self._jobs)]

    def counts(self) -> tuple[int, int]:
        active = sum(1 for j in self._jobs.values() if j.state in {"starting", "running"})
        queued = sum(1 for j in self._jobs.values() if j.state == "queued")
        return active, queued

    def topology_out(self) -> dict[str, Any]:
        # Always report against the mask as it is RIGHT NOW (the scheduler
        # tick also refreshes ~4x/s, but a direct query must be current).
        self.refresh_current_mask()
        free = self.allocator.free_snapshot()
        nodes = []
        for node, cores in sorted(self.topology.nodes.items()):
            nodes.append(
                {
                    "numa_node": node,
                    "physical_cores": len(cores),
                    "eligible_whole_cores": len(
                        self.allocator.eligible.get(node, [])
                    ),
                    "free_whole_cores": len(free.get(node, [])),
                    "cores": [c.to_dict() for c in cores],
                }
            )
        return {
            "online_cpus": sorted(self.topology.online_cpus),
            "service_affinity_cpus": sorted(self.allocator.affinity),
            "eligible_whole_core_total": self.allocator.eligible_total,
            "nodes": nodes,
            "ineligible_cores": self.allocator.ineligible,
        }

    def to_out(self, job: Job, include_events: bool = False) -> JobOut:
        from .models import AllocatedCore, JobEvent

        cores = [AllocatedCore(**c.to_dict()) for c in job.lease.cores] if job.lease else []
        return JobOut(
            id=job.id,
            name=job.name,
            duration_seconds=job.duration_seconds,
            physical_cores=job.physical_cores,
            state=job.state,  # type: ignore[arg-type]
            cancel_requested=job.cancel_requested,
            numa_node=job.lease.numa_node if job.lease else None,
            allocated_cores=cores,
            bound_cpus=job.lease.cpus if job.lease else [],
            pid=job.pid,
            ops_per_second=job.ops_per_second,
            total_operations=job.total_operations,
            elapsed_seconds=job.elapsed_seconds,
            failure_reason=job.failure_reason,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            events=[JobEvent(**e) for e in job.events] if include_events else [],
        )

    # ------------------------------------------------------------------ submit
    def create_job(self, duration_seconds: float, physical_cores: int,
                   name: str | None = None) -> Job:
        if len(self._jobs) >= settings.max_jobs:
            raise RuntimeError(f"作业记录数已达上限 {settings.max_jobs}，请先清理历史作业")
        job = Job(
            id=uuid.uuid4().hex[:12],
            duration_seconds=float(duration_seconds),
            physical_cores=int(physical_cores),
            name=name,
        )
        self._jobs[job.id] = job
        self._queue.append(job.id)
        job.add_event(
            "accepted",
            {
                "duration_seconds": job.duration_seconds,
                "physical_cores": job.physical_cores,
                "name": job.name,
            },
        )
        self._wake.set()
        return job

    # ------------------------------------------------------------------ cancel
    def request_cancel(self, job_id: str) -> tuple[Job, bool]:
        job = self.get(job_id)
        if job.state in TERMINAL_STATES:
            return job, False
        if not job.cancel_requested:
            job.add_event("cancel_requested", {"from_state": job.state})
        job.cancel_requested = True
        job.cancel_event.set()
        if job.state == "queued":
            # Never allocated anything: settle immediately and drop the queue
            # entry so the scheduler cannot dispatch it later.
            try:
                self._queue.remove(job.id)
            except ValueError:
                pass
            job.state = "cancelled"
            job.finished_at = _now_iso()
            job.failure_reason = "作业在排队等待阶段被取消：未分配整核、未启动跑分"
            job.add_event("cancelled_while_queued")
            job.add_event("terminal", {"state": "cancelled"})
            self._wake.set()
        return job, True

    # ------------------------------------------------------------------ scheduler
    async def _scheduler_loop(self) -> None:
        while not self._closing:
            try:
                await asyncio.wait_for(self._wake.wait(),
                                       timeout=settings.scheduler_tick_seconds)
            except asyncio.TimeoutError:
                pass
            self._wake.clear()
            try:
                self._schedule_pending()
            except Exception:  # noqa: BLE001 - scheduler must survive
                logger.exception("scheduler scan failed")

    def _schedule_pending(self) -> None:
        """One scan of the queue; dispatch every job that currently fits."""
        # Re-read the live mask before any capacity/allocation decision so a
        # runtime taskset narrowing (or widening) is reflected in this scan.
        self.refresh_current_mask()
        pending = list(self._queue)
        self._queue.clear()
        for job_id in pending:
            job = self._jobs.get(job_id)
            if job is None or job.state != "queued":
                continue
            if job.cancel_requested:
                job.state = "cancelled"
                job.finished_at = _now_iso()
                job.failure_reason = "取消已受理，作业不再派工"
                job.add_event("terminal", {"state": "cancelled"})
                continue

            n = job.physical_cores
            if not self.allocator.capacity_exists(n):
                # The request can never be assembled from eligible whole cores
                # on any single NUMA node -> reject dispatch with a reason.
                job.state = "failed"
                job.failure_reason = self.allocator.capacity_report(n)
                job.finished_at = _now_iso()
                job.add_event("dispatch_rejected", {"reason": job.failure_reason})
                job.add_event("terminal", {"state": "failed", "reason": job.failure_reason})
                continue

            lease = self.allocator.allocate(job_id, n)
            if lease is None:
                # Cores are busy right now; stay queued.  Later jobs are still
                # scanned so smaller jobs with enough free cores can start.
                self._queue.append(job_id)
                continue

            job.lease = lease
            job.state = "starting"
            job.add_event("cores_allocated", lease.to_dict())
            task = asyncio.create_task(self._run_job(job_id), name=f"job-{job_id}")
            self._runner_tasks.add(task)
            task.add_done_callback(self._runner_tasks.discard)

    # ------------------------------------------------------------------ runner
    async def _run_job(self, job_id: str) -> None:
        job = self._jobs[job_id]
        mask_revoked = False
        try:
            outcome = await self._execute_job(job)
            mask_revoked = outcome == OUTCOME_MASK_REVOKED
        except asyncio.CancelledError:
            job.add_event("runner_task_cancelled")
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("job %s failed with unexpected error", job_id)
            if job.state not in TERMINAL_STATES:
                job.state = "failed"
                job.failure_reason = f"调度器内部错误: {type(exc).__name__}: {exc}"
                job.finished_at = _now_iso()
                job.add_event("terminal", {"state": "failed", "reason": job.failure_reason})
        finally:
            # THE release point: kill if needed, wait for the child to exit and
            # be reaped, and only then return the cores to the pool.  For a
            # mask-revoked attempt the settlement is deferred: this runner is
            # about to re-queue the SAME job for a fresh dispatch.  A cancel
            # accepted meanwhile is still settled as cancelled here.
            await self._reap_and_release(job, defer_settlement=mask_revoked)
            self._wake.set()

        if mask_revoked and not job.cancel_requested and not self._closing:
            # The revoked attempt's child is reaped and its lease released.
            # Hand the same job back to the queue; the next scheduler scan
            # refreshes the current mask and allocates a fresh whole-core
            # lease (or fails it if no node can assemble the request).
            job.lease = None
            job.proc = None
            job.pid = None
            job.state = "queued"
            job.finished_at = None
            job.add_event(
                "mask_redispatch_queued",
                {
                    "current_service_affinity": sorted(self.allocator.affinity),
                    "reason": (
                        "开跑前掩码复核发现所领整核已不在当前亲和掩码内；"
                        "本次启动已中止，子进程已退出并回收，旧租约已释放，"
                        "同一作业按当前掩码重新派工"
                    ),
                },
            )
            self._queue.append(job.id)
            self._wake.set()

    async def _execute_job(self, job: Job) -> None:
        assert job.lease is not None
        cpus = job.lease.cpus
        cmd = [
            sys.executable,
            "-m",
            "app.bench_worker",
            "--duration",
            f"{job.duration_seconds:g}",
            "--cpus",
            ",".join(str(c) for c in cpus),
        ]
        job.add_event("child_spawning", {"command": cmd, "cwd": str(PROJECT_ROOT)})
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=str(PROJECT_ROOT),
                start_new_session=True,  # own process group for group kill
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
            )
        except OSError as exc:
            raise BindError(f"启动内置基准子进程失败: {exc!r}") from exc

        job.proc = proc
        job.pid = proc.pid
        job.add_event("child_spawned", {"pid": proc.pid})

        # ---- bind the child BEFORE any benchmark code is allowed to run ----
        try:
            os.sched_setaffinity(proc.pid, set(cpus))
        except OSError as exc:
            self._signal_group(proc, signal.SIGTERM)
            raise BindError(
                f"绑核失败 sched_setaffinity(pid={proc.pid}, cpus={cpus}): {exc}"
            ) from exc
        try:
            actual = sorted(os.sched_getaffinity(proc.pid))
        except OSError as exc:
            self._signal_group(proc, signal.SIGTERM)
            raise BindError(f"绑核校验失败 sched_getaffinity(pid={proc.pid}): {exc}") from exc
        if actual != sorted(cpus):
            self._signal_group(proc, signal.SIGTERM)
            raise BindError(
                f"绑核校验不一致: 期望逻辑CPU {sorted(cpus)}，子进程实际掩码 {actual}"
            )
        job.add_event(
            "affinity_bound",
            {"pid": proc.pid, "bound_cpus": actual, "verified": True},
        )

        # Drain pipes concurrently so a verbose child can never block.
        stdout_task = asyncio.create_task(proc.stdout.read())  # type: ignore[union-attr]
        stderr_task = asyncio.create_task(proc.stderr.read())  # type: ignore[union-attr]

        # ---- cancellable startup window (gate still closed) ----
        if await self._startup_gate_cancelled(job):
            # Terminal state is settled by _reap_and_release in _run_job's
            # finally, AFTER kill -> reap -> release; so a poller never sees
            # 'cancelled' while the cores are still reserved.
            job.failure_reason = (
                "取消在启动阶段受理：绑核虽已就绪，开始闸门未开启，跑分未派发"
            )
            job.add_event("cancel_before_gate", {"bound_cpus": cpus})
            return OUTCOME_COMPLETED

        # ---- FINAL mask re-validation immediately before opening the gate ----
        # The service mask may have been narrowed by an external taskset /
        # cpuset change after this lease was allocated (and during the startup
        # delay).  If the leased whole cores are no longer fully inside the
        # current mask, do NOT start the run: abort this attempt and let
        # _run_job's finally kill/reap/release, after which the same job is
        # re-queued and dispatched against the current mask.
        revoke_detail = self._lease_mask_revoked(job)
        if revoke_detail is not None:
            job.add_event("mask_check_failed", revoke_detail)
            logger.warning(
                "job=%s pre-GO mask re-check failed for lease node=%s cpus=%s: %s",
                job.id, job.lease.numa_node, cpus, revoke_detail["invalid_cores"],
            )
            for drain_task in (stdout_task, stderr_task):
                if not drain_task.done():
                    drain_task.cancel()
            await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
            return OUTCOME_MASK_REVOKED

        # ---- open the gate: benchmark may start now ----
        try:
            assert proc.stdin is not None
            proc.stdin.write(b"GO\n")
            await proc.stdin.drain()
            proc.stdin.close()
        except (BrokenPipeError, ConnectionResetError, RuntimeError) as exc:
            job.add_event("gate_write_error", {"error": repr(exc)})
        job.add_event("start_gate_opened", {"pid": proc.pid})
        job.state = "running"
        job.started_at = _now_iso()
        job.add_event(
            "benchmark_running",
            {"bound_cpus": cpus, "duration_seconds": job.duration_seconds},
        )

        # ---- run until the benchmark exits or cancel is accepted ----
        exited = await self._wait_exit_or_cancel(proc, job.cancel_event)

        if job.cancel_requested and not exited:
            job.failure_reason = "作业运行中被取消，基准进程组将被终止并回收"
            job.add_event("cancel_during_run", {"pid": proc.pid})
            # The finally block performs SIGTERM/SIGKILL + reap + release and
            # then settles job.state = cancelled.
            return OUTCOME_COMPLETED

        stdout_text, stderr_text = await self._drain_outputs(stdout_task, stderr_task)

        if job.cancel_requested:
            # Cancel raced with natural exit; the accepted cancel wins the
            # terminal state, which the finally settles after reaping.
            job.failure_reason = job.failure_reason or "作业结束时刻取消已受理"
            job.add_event("cancel_after_exit_race", {"returncode": proc.returncode})
            return OUTCOME_COMPLETED

        rc = proc.returncode
        if rc is not None and rc != 0:
            reason = self._failure_reason_from_output(rc, stderr_text, stdout_text)
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event("benchmark_exited", {"returncode": rc})
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return OUTCOME_COMPLETED

        result = self._parse_result_line(stdout_text)
        if result is None:
            tail = self._tail(stderr_text, 2000)
            reason = "基准子进程已退出但未返回有效的结果行"
            if tail:
                reason += f"；stderr 摘要: {tail}"
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return OUTCOME_COMPLETED

        job.result = result
        job.total_operations = int(result.get("total_operations") or 0)
        job.ops_per_second = float(result.get("ops_per_second") or 0.0)
        job.elapsed_seconds = float(result.get("wall_elapsed_seconds") or 0.0)
        warnings = result.get("warnings") or []
        if warnings:
            job.add_event("benchmark_warnings", {"warnings": warnings})
        job.state = "succeeded"
        job.finished_at = _now_iso()
        job.add_event(
            "benchmark_finished",
            {
                "returncode": rc,
                "ops_per_second": job.ops_per_second,
                "total_operations": job.total_operations,
                "elapsed_seconds": job.elapsed_seconds,
                "logical_cpus": result.get("logical_cpus"),
            },
        )
        job.add_event("terminal", {"state": "succeeded"})
        return OUTCOME_COMPLETED

    def _lease_mask_revoked(self, job: Job) -> dict[str, Any] | None:
        """Re-read the live service mask and verify the leased whole cores are
        still fully inside it.

        Returns ``None`` when the lease remains valid; otherwise returns a
        detail dict describing the stale/invalid cores (logged as a
        ``mask_check_failed`` event and driving the abort-redispatch path).
        """
        assert job.lease is not None
        change = self.refresh_current_mask()
        if self.allocator.lease_is_current(job.lease):
            return None
        invalid: list[dict[str, Any]] = []
        for core in job.lease.cores:
            missing_mask = [
                cpu for cpu in core.logical_cpus if cpu not in self.allocator.affinity
            ]
            not_online = [
                cpu for cpu in core.logical_cpus if cpu not in self.topology.online_cpus
            ]
            if missing_mask or not_online:
                invalid.append(
                    {
                        "numa_node": core.numa_node,
                        "package_id": core.package_id,
                        "core_id": core.core_id,
                        "logical_cpus": list(core.logical_cpus),
                        "missing_from_current_mask": missing_mask,
                        "not_online": not_online,
                    }
                )
        return {
            "current_service_affinity": sorted(self.allocator.affinity),
            "lease_numa_node": job.lease.numa_node,
            "leased_bound_cpus": job.lease.cpus,
            "invalid_cores": invalid,
            "mask_change": {
                key: change.get(key)
                for key in ("eligible_counts", "became_eligible", "became_ineligible")
            },
            "next_action": "abort_launch -> kill/reap child -> release lease "
                           "-> requeue same job -> redispatch by current mask",
        }

    async def _startup_gate_cancelled(self, job: Job) -> bool:
        """Check cancellation at the post-bind / pre-GO checkpoint and during
        the optional configurable startup delay."""
        if job.cancel_event.is_set():
            return True
        if self._gate_delay_override is not None:
            delay = max(0.0, self._gate_delay_override)
        else:
            delay = settings.startup_gate_delay_seconds
        if delay <= 0:
            return False
        loop = asyncio.get_running_loop()
        deadline = loop.time() + delay
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return False
            try:
                await asyncio.wait_for(job.cancel_event.wait(),
                                       timeout=min(0.02, remaining))
                return True  # cancel event became set
            except asyncio.TimeoutError:
                continue

    @staticmethod
    async def _wait_exit_or_cancel(proc: asyncio.subprocess.Process,
                                   cancel_event: asyncio.Event) -> bool:
        """Return True if the child exited first, False if cancel fired first."""
        exit_task = asyncio.create_task(proc.wait())
        cancel_task = asyncio.create_task(cancel_event.wait())
        try:
            done, _pending = await asyncio.wait(
                {exit_task, cancel_task}, return_when=asyncio.FIRST_COMPLETED
            )
            return exit_task in done and proc.returncode is not None
        finally:
            for task in (exit_task, cancel_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(exit_task, cancel_task, return_exceptions=True)

    async def _drain_outputs(self, stdout_task: asyncio.Task,
                             stderr_task: asyncio.Task) -> tuple[str, str]:
        try:
            stdout_b = await asyncio.wait_for(
                stdout_task, timeout=settings.output_drain_timeout_seconds)
        except asyncio.TimeoutError:
            stdout_b = b""
        try:
            stderr_b = await asyncio.wait_for(
                stderr_task, timeout=settings.output_drain_timeout_seconds)
        except asyncio.TimeoutError:
            stderr_b = b""
        return (
            stdout_b.decode("utf-8", errors="replace") if stdout_b else "",
            stderr_b.decode("utf-8", errors="replace") if stderr_b else "",
        )

    # ------------------------------------------------------------------ reap
    def _signal_group(self, proc: asyncio.subprocess.Process, sig: int) -> None:
        try:
            os.killpg(proc.pid, sig)
            return
        except ProcessLookupError:
            return
        except OSError:
            pass
        try:
            proc.send_signal(sig)
        except Exception:  # noqa: BLE001
            logger.debug("send_signal(%s) failed for pid %s", sig, proc.pid)

    async def _reap_and_release(self, job: Job,
                                defer_settlement: bool = False) -> None:
        proc = job.proc
        if proc is not None:
            if proc.returncode is None:
                self._signal_group(proc, signal.SIGTERM)
                try:
                    await asyncio.wait_for(
                        proc.wait(), timeout=settings.cancel_grace_seconds)
                except asyncio.TimeoutError:
                    job.add_event("kill_escalation", {"signal": "SIGKILL"})
                    self._signal_group(proc, signal.SIGKILL)
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=10.0)
                    except asyncio.TimeoutError:
                        logger.error(
                            "job %s child pid %s still alive after SIGKILL",
                            job.id, proc.pid,
                        )
            # proc.wait() has returned => the direct child is exited and
            # reaped by the event-loop child watcher.
            job.add_event(
                "child_reaped",
                {"pid": proc.pid, "returncode": proc.returncode},
            )

        if job.lease is not None and not job.lease.released:
            cpus = job.lease.cpus
            node = job.lease.numa_node
            self.allocator.release(job.lease)
            job.add_event(
                "cores_released",
                {"numa_node": node, "bound_cpus": cpus},
            )

        # Settle the terminal state LAST, after the child has been reaped and
        # the lease returned to the allocator.  Normal success/failure paths
        # already set their terminal state inside _execute_job; cancellation
        # paths arrive here still active and are settled exactly now.
        if job.state not in TERMINAL_STATES:
            if defer_settlement and not job.cancel_requested:
                # Mask-revoked attempt: _run_job will transition this same job
                # back to "queued" and re-dispatch it; do not mark it failed.
                return
            if job.cancel_requested:
                job.state = "cancelled"
                job.failure_reason = job.failure_reason or (
                    "作业被取消：基准进程组已终止并回收，所领整核已释放"
                )
            else:
                job.state = "failed"
                job.failure_reason = job.failure_reason or "作业结束但未记录终态"
            job.finished_at = _now_iso()
            job.add_event(
                "terminal",
                {"state": job.state, "reason": job.failure_reason},
            )
        elif job.finished_at is None:
            job.finished_at = _now_iso()

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _tail(text: str, limit: int = 2000) -> str:
        text = text.strip()
        if len(text) <= limit:
            return text
        return "..." + text[-limit:]

    def _failure_reason_from_output(self, rc: int, stderr_text: str,
                                    stdout_text: str) -> str:
        tail = self._tail(stderr_text, 1500)
        if not tail:
            result_hint = self._parse_result_line(stdout_text)
            if result_hint and result_hint.get("warnings"):
                tail = "; ".join(result_hint["warnings"])[:1500]
        reason = f"基准子进程异常退出（returncode={rc}）"
        if tail:
            reason += f"；stderr: {tail}"
        return reason

    @staticmethod
    def _parse_result_line(stdout_text: str) -> dict[str, Any] | None:
        for line in stdout_text.splitlines():
            line = line.strip()
            if line.startswith("BENCH_RESULT_JSON "):
                payload = line[len("BENCH_RESULT_JSON "):].strip()
                try:
                    data = json.loads(payload)
                except json.JSONDecodeError:
                    continue
                if isinstance(data, dict):
                    return data
        return None
