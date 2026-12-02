"""Regression tests for runtime affinity-mask changes (taskset / cpuset).

Covers the fixed whole-core dispatch semantics:

* eligibility is recomputed from the *current* mask;
* a mask revocation at the pre-GO checkpoint aborts the attempt, reaps the
  child and re-dispatches the SAME job on cores valid under the new mask;
* cores held by a running job stay occupied across mask remove/restore and
  are not reused until the child is reaped and the lease released;
* a mask under which no NUMA node can assemble the request fails the job with
  an explicit per-node capacity reason.

The synthetic sysfs tree uses CPU ids 0..7 which are online on the test host,
so the real ``app.bench_worker`` child can actually be spawned and pinned
(and the manager's mask provider is faked -- the real process mask is never
touched by these tests).
"""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from app.manager import TERMINAL_STATES, JobManager
from app.topology import CoreAllocator, discover_topology
from tests.fake_sysfs import build_pair_topology


def _four_core_root(tmp: Path) -> Path:
    # Four physical cores with sibling pairs (0,1) (2,3) (4,5) (6,7), one NUMA.
    return build_pair_topology(
        tmp, [(0, 1), (2, 3), (4, 5), (6, 7)]
    )


async def _wait_state(job, state: str, timeout: float = 15.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if job.state == state:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(
        f"job {job.id} did not reach state {state}; last={job.state} "
        f"events={[e['event'] for e in job.events]}"
    )


async def _wait_terminal(job, timeout: float = 40.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if job.state in TERMINAL_STATES:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"job {job.id} did not terminate; state={job.state} "
        f"events={[e['event'] for e in job.events]}"
    )


async def _wait_settled(job, timeout: float = 40.0) -> None:
    """Terminal AND the runner's reap/release events have been logged."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        names = [e["event"] for e in job.events]
        if job.state in TERMINAL_STATES and "cores_released" in names:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"job {job.id} not settled; state={job.state} "
        f"events={[e['event'] for e in job.events]}"
    )


async def _wait_fully_released(mgr: JobManager, job, timeout: float = 40.0) -> None:
    """Terminal and every lease of every attempt has been released."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if job.state in TERMINAL_STATES and not mgr.allocator.occupied:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"job {job.id} terminal but leases still occupied: "
        f"state={job.state} occupied={sorted(mgr.allocator.occupied)} "
        f"events={[e['event'] for e in job.events]}"
    )


class DynamicAllocatorMaskTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _four_core_root(Path(self._tmp.name))
        self.topo = discover_topology(self.root, affinity_cpus={0, 1, 2, 3, 4, 5, 6, 7})

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_refresh_recomputes_eligibility_but_keeps_occupancy(self) -> None:
        alloc = CoreAllocator(self.topo)
        holder = alloc.allocate("holder", 2)
        assert holder is not None
        self.assertEqual(holder.cpus, [0, 1, 2, 3])

        # Runtime narrowing to the last two whole cores only.
        change = alloc.refresh_mask({4, 5, 6, 7})
        self.assertEqual(change["eligible_counts"], {0: 2})
        self.assertEqual(
            sorted(c.key for c in alloc.eligible[0]),
            [(0, 0, 2), (0, 0, 3)],
        )
        # Holder's cores are occupied AND now ineligible; the two eligible
        # cores are the only free ones.
        self.assertEqual(alloc.free_core_count(0), 2)

        # Restore the full mask while the holder lease is still alive: its
        # cores must NOT become free/reusable.
        alloc.refresh_mask({0, 1, 2, 3, 4, 5, 6, 7})
        self.assertEqual(alloc.free_core_count(0), 2)
        other = alloc.allocate("other", 2)
        assert other is not None
        self.assertEqual(other.cpus, [4, 5, 6, 7])
        held_keys = {c.key for c in holder.cores}
        other_keys = {c.key for c in other.cores}
        self.assertTrue(held_keys.isdisjoint(other_keys))

        # Only after reap -> release may the held cores be reused.
        alloc.release(holder)
        alloc.release(other)
        self.assertEqual(alloc.free_core_count(0), 4)
        again = alloc.allocate("again", 2)
        assert again is not None
        self.assertEqual(again.cpus, [0, 1, 2, 3])
        alloc.release(again)

    def test_split_sibling_mask_has_zero_capacity_with_report(self) -> None:
        alloc = CoreAllocator(self.topo)
        alloc.refresh_mask({0, 2, 4, 6})  # one thread per pair
        self.assertEqual(alloc.eligible_total, 0)
        self.assertFalse(alloc.capacity_exists(1))
        report = alloc.capacity_report(1)
        self.assertIn("当前亲和掩码", report)
        self.assertIn("{0: 0}", report)


class RuntimeScanMaskTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _four_core_root(Path(self._tmp.name))
        self.topo = discover_topology(
            self.root, affinity_cpus={0, 1, 2, 3, 4, 5, 6, 7}
        )
        self.mask_state: dict[str, frozenset[int]] = {
            "mask": frozenset({0, 1, 2, 3, 4, 5, 6, 7})
        }
        self.mgr = JobManager(
            self.topo,
            mask_provider=lambda: self.mask_state["mask"],
            startup_gate_delay_seconds=0.0,
        )

    async def asyncTearDown(self) -> None:
        self._tmp.cleanup()

    async def test_scan_fails_job_when_live_mask_cannot_assemble(self) -> None:
        job = self.mgr.create_job(duration_seconds=1.0, physical_cores=3)
        # Runtime taskset narrowing leaves exactly one whole core.
        self.mask_state["mask"] = frozenset({0, 1})
        self.mgr._schedule_pending()
        self.assertEqual(job.state, "failed")
        self.assertIsNotNone(job.failure_reason)
        self.assertIn("{0: 1}", job.failure_reason or "")
        self.assertEqual(self.mgr._queue, [])
        self.assertIsNone(job.lease)
        # All one eligible core is still free (nothing was dispatched).
        self.assertEqual(self.mgr.allocator.free_core_count(0), 1)


class MaskRedispatchE2ETests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _four_core_root(Path(self._tmp.name))
        self.topo = discover_topology(
            self.root, affinity_cpus={0, 1, 2, 3, 4, 5, 6, 7}
        )
        self.mask_state: dict[str, frozenset[int]] = {
            "mask": frozenset({0, 1, 2, 3, 4, 5, 6, 7})
        }
        # 250 ms post-bind/pre-GO window so the mask flip is deterministic,
        # mirroring JOB_STARTUP_GATE_DELAY_MS used by the e2e harness.
        self.mgr = JobManager(
            self.topo,
            mask_provider=lambda: self.mask_state["mask"],
            startup_gate_delay_seconds=0.25,
        )
        await self.mgr.start()

    async def asyncTearDown(self) -> None:
        await self.mgr.aclose()
        self._tmp.cleanup()

    async def test_pre_go_mask_narrow_aborts_and_redispatches_same_job(self) -> None:
        job = self.mgr.create_job(
            duration_seconds=0.6, physical_cores=1, name="redispatch-inproc"
        )

        async def flip_after_bind() -> None:
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 10.0
            while loop.time() < deadline:
                if any(e["event"] == "affinity_bound" for e in job.events):
                    await asyncio.sleep(0.05)
                    # Remove the first allocated core (0,1) from the mask but
                    # keep two other whole cores ((4,5),(6,7)).
                    self.mask_state["mask"] = frozenset({4, 5, 6, 7})
                    return
                await asyncio.sleep(0.005)

        watcher = asyncio.create_task(flip_after_bind())
        await _wait_fully_released(self.mgr, job, timeout=40.0)
        await watcher

        self.assertEqual(job.state, "succeeded", msg=job.failure_reason)
        self.assertIsNotNone(job.ops_per_second)
        self.assertGreater(job.ops_per_second or 0, 0)

        names = [e["event"] for e in job.events]
        self.assertIn("mask_check_failed", names)
        self.assertIn("mask_redispatch_queued", names)
        # Two dispatch attempts -> two lease allocations.
        alloc_events = [e for e in job.events if e["event"] == "cores_allocated"]
        self.assertEqual(len(alloc_events), 2, msg=names)
        self.assertEqual(alloc_events[0]["detail"]["bound_cpus"], [0, 1])
        # The deterministic first eligible free core under the new mask is (4,5).
        self.assertEqual(alloc_events[1]["detail"]["bound_cpus"], [4, 5])
        self.assertEqual(job.lease is not None and job.lease.cpus, [4, 5])

        fail_detail = next(
            e["detail"] for e in job.events if e["event"] == "mask_check_failed"
        )
        self.assertEqual(fail_detail["current_service_affinity"], [4, 5, 6, 7])
        self.assertEqual(fail_detail["leased_bound_cpus"], [0, 1])
        self.assertEqual(
            fail_detail["invalid_cores"][0]["missing_from_current_mask"], [0, 1]
        )

        # Required ordering: failed check -> child reaped -> old lease
        # released -> requeue -> new allocation -> (only then) gate opened.
        i_check = names.index("mask_check_failed")
        i_reap1 = names.index("child_reaped")
        i_rel1 = names.index("cores_released")
        i_queue = names.index("mask_redispatch_queued")
        i_alloc2 = names.index("cores_allocated", i_queue)
        i_gate = names.index("start_gate_opened")
        self.assertLess(i_check, i_reap1)
        self.assertLessEqual(i_reap1, i_rel1)
        self.assertLess(i_rel1, i_queue)
        self.assertLess(i_queue, i_alloc2)
        self.assertLess(i_alloc2, i_gate)
        # The aborted first attempt never opened a gate; exactly one GO.
        self.assertEqual(names.count("start_gate_opened"), 1)
        # Under the still-narrowed mask exactly two whole cores are eligible
        # and both are free after the successful second attempt released them.
        self.assertEqual(self.mgr.allocator.eligible_total, 2)
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)
        # Restoring the mask brings all four whole cores back to the pool.
        self.mask_state["mask"] = frozenset({0, 1, 2, 3, 4, 5, 6, 7})
        self.mgr.refresh_current_mask()
        self.assertEqual(self.mgr.allocator.free_core_count(0), 4)


class HeldCoreMaskChurnTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _four_core_root(Path(self._tmp.name))
        self.topo = discover_topology(
            self.root, affinity_cpus={0, 1, 2, 3, 4, 5, 6, 7}
        )
        self.mask_state: dict[str, frozenset[int]] = {
            "mask": frozenset({0, 1, 2, 3, 4, 5, 6, 7})
        }
        self.mgr = JobManager(
            self.topo,
            mask_provider=lambda: self.mask_state["mask"],
            startup_gate_delay_seconds=0.0,
        )
        await self.mgr.start()

    async def asyncTearDown(self) -> None:
        await self.mgr.aclose()
        self._tmp.cleanup()

    async def test_held_core_removed_and_readded_not_reused_before_reap(self) -> None:
        holder = self.mgr.create_job(
            duration_seconds=3.0, physical_cores=2, name="holder-churn"
        )
        await _wait_state(holder, "running")
        self.assertEqual(holder.lease is not None and holder.lease.cpus, [0, 1, 2, 3])
        holder_keys = {c.key for c in holder.lease.cores}

        # Remove the holder's cores from the live mask while it keeps running.
        self.mask_state["mask"] = frozenset({4, 5, 6, 7})
        other = self.mgr.create_job(
            duration_seconds=0.8, physical_cores=2, name="other-during-removal"
        )
        await _wait_settled(other, timeout=40.0)
        self.assertEqual(other.state, "succeeded", msg=other.failure_reason)
        self.assertEqual(other.lease is not None and other.lease.cpus, [4, 5, 6, 7])
        self.assertTrue(
            holder_keys.isdisjoint({c.key for c in other.lease.cores})
        )

        # Add the holder's cores back to the mask while the holder is still
        # alive and unreaped.  Its cores must still be occupied.
        self.mask_state["mask"] = frozenset({0, 1, 2, 3, 4, 5, 6, 7})
        self.mgr.refresh_current_mask()
        # 4 eligible whole cores; holder holds 2; other released its 2.
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)
        self.assertEqual(len(self.mgr.allocator.occupied), 2)

        # The holder itself runs to completion on its original binding.
        await _wait_settled(holder, timeout=45.0)
        self.assertEqual(holder.state, "succeeded", msg=holder.failure_reason)
        self.assertEqual(holder.lease is not None and holder.lease.cpus, [0, 1, 2, 3])
        self.assertEqual(self.mgr.allocator.free_core_count(0), 4)
        self.assertEqual(len(self.mgr.allocator.occupied), 0)

        # Only now may a new job take the holder's deterministic first cores.
        reuse = self.mgr.create_job(
            duration_seconds=0.5, physical_cores=2, name="reuse-after-reap"
        )
        await _wait_settled(reuse, timeout=40.0)
        self.assertEqual(reuse.state, "succeeded", msg=reuse.failure_reason)
        self.assertEqual(reuse.lease is not None and reuse.lease.cpus, [0, 1, 2, 3])


if __name__ == "__main__":
    unittest.main(verbosity=2)
