#!/usr/bin/env python3
"""Real taskset end-to-end verification for dynamic CPU-mask whole-core dispatch.

This driver talks to a RUNNING cpu-scheduler service (started by
``scripts/run_mask_redispatch_check.sh`` or manually) and changes the
*service process* affinity mask with the real ``taskset(1)`` at the exact
moments the requirement describes:

  S1. Narrow the service mask AFTER a job has been bound (``affinity_bound``)
      but BEFORE its start gate opens.  The fixed service must detect the
      leased whole core as no-longer-eligible at the pre-GO re-check, abort
      the launch, reap the child, release the lease, and re-dispatch the SAME
      job on whole cores that satisfy the current mask; the job then succeeds
      on CPUs inside the new mask.

  S2. While a long holder job is RUNNING on two whole cores, remove those
      cores from the service mask and then add them back.  The holder must
      finish on its original binding; its cores must not be reused until it
      is reaped.  Other jobs that can assemble enough free whole cores under
      the current mask start and succeed (including a job that briefly queues
      because the node has capacity but not enough free cores yet).

  S3. Runtime masks under which no NUMA node can assemble the requested whole
      cores must make new jobs ``failed`` with an explicit per-node reason
      (split-sibling mask -> {0: 0}; one whole core but requesting two).

Stdlib only.  Writes a JSON report when ``--report`` is given and exits
non-zero if any check fails.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

TERMINAL = {"succeeded", "cancelled", "failed"}


# --------------------------------------------------------------------------- #
# tiny HTTP client
# --------------------------------------------------------------------------- #
class Client:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def request(self, method: str, path: str, body=None, timeout: float = 30.0):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(
            self.base + path, data=data, method=method, headers=headers
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                return exc.code, json.loads(raw)
            except json.JSONDecodeError:
                return exc.code, {"detail": raw}
        except Exception as exc:  # connection errors etc.
            return 0, {"_connection_error": repr(exc)}

    def wait_health(self, deadline_s: float = 40.0) -> dict:
        t0 = time.time()
        last = None
        while time.time() - t0 < deadline_s:
            status, body = self.request("GET", "/health", timeout=3)
            if status == 200 and isinstance(body, dict) and body.get("status") == "ok":
                return body
            last = (status, body)
            time.sleep(0.2)
        raise RuntimeError(f"health wait failed: {last}")

    def job(self, job_id: str) -> dict:
        status, body = self.request("GET", f"/jobs/{job_id}")
        if status != 200:
            raise RuntimeError(f"GET /jobs/{job_id} -> {status}: {body}")
        return body

    def topology(self) -> dict:
        status, body = self.request("GET", "/api/topology", timeout=10)
        if status != 200:
            raise RuntimeError(f"GET /topology -> {status}: {body}")
        return body


# --------------------------------------------------------------------------- #
# taskset helpers
# --------------------------------------------------------------------------- #
def format_cpu_list(cpus) -> str:
    cpus = sorted(set(int(c) for c in cpus))
    if not cpus:
        return ""
    ranges: list[str] = []
    start = prev = cpus[0]
    for cpu in cpus[1:]:
        if cpu == prev + 1:
            prev = cpu
            continue
        ranges.append(f"{start}-{prev}" if start != prev else str(start))
        start = prev = cpu
    ranges.append(f"{start}-{prev}" if start != prev else str(start))
    return ",".join(ranges)


_AFF_RE = re.compile(r"affinity list:\s*([0-9,\-]+)")


def taskset_get_mask(pid: int) -> set[int]:
    out = subprocess.run(
        ["taskset", "-pc", str(pid)], capture_output=True, text=True, timeout=5
    )
    if out.returncode != 0:
        raise RuntimeError(f"taskset -pc {pid} failed: {out.stderr.strip()}")
    m = _AFF_RE.search(out.stdout)
    if not m:
        raise RuntimeError(f"cannot parse taskset output: {out.stdout!r}")
    return parse_list(m.group(1))


def parse_list(text: str) -> set[int]:
    cpus: set[int] = set()
    for chunk in text.split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        if "-" in chunk:
            lo, hi = chunk.split("-", 1)
            cpus.update(range(int(lo), int(hi) + 1))
        else:
            cpus.add(int(chunk))
    return cpus


def taskset_set_mask(pid: int, cpus) -> set[int]:
    spec = format_cpu_list(cpus)
    out = subprocess.run(
        ["taskset", "-cp", spec, str(pid)],
        capture_output=True, text=True, timeout=5,
    )
    if out.returncode != 0:
        raise RuntimeError(f"taskset -cp {spec} {pid} failed: {out.stderr.strip()}")
    actual = taskset_get_mask(pid)
    if actual != set(int(c) for c in cpus):
        raise RuntimeError(
            f"taskset set {spec} on pid {pid} but readback={sorted(actual)}"
        )
    return actual


# --------------------------------------------------------------------------- #
# reporting / polling helpers
# --------------------------------------------------------------------------- #
class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.started = time.time()

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
        return ok

    def summary(self) -> tuple[int, int]:
        passed = sum(1 for c in self.checks if c["ok"])
        return passed, len(self.checks) - passed


def event_names(job: dict) -> list[str]:
    return [e["event"] for e in job.get("events", [])]


def wait_for_event(client: Client, job_id: str, event: str,
                   timeout: float = 15.0, interval: float = 0.01) -> dict:
    t0 = time.time()
    job = {}
    while time.time() - t0 < timeout:
        job = client.job(job_id)
        if event in event_names(job):
            return job
        if job.get("state") in TERMINAL:
            return job
        time.sleep(interval)
    return job


def wait_terminal(client: Client, job_id: str, timeout: float = 90.0) -> dict:
    t0 = time.time()
    job = {}
    while time.time() - t0 < timeout:
        job = client.job(job_id)
        if job.get("state") in TERMINAL:
            return job
        time.sleep(0.05)
    return job


def wait_released(client: Client, job_id: str, expected_release_events: int = 1,
                  timeout: float = 90.0) -> dict:
    """Wait for terminal state and at least N cores_released events."""
    t0 = time.time()
    job = {}
    while time.time() - t0 < timeout:
        job = client.job(job_id)
        rel = event_names(job).count("cores_released")
        if job.get("state") in TERMINAL and rel >= expected_release_events:
            return job
        time.sleep(0.05)
    return job


def topology_maps(topo: dict):
    core_siblings: dict[tuple, set[int]] = {}
    all_cores: list[dict] = []
    for node in topo["nodes"]:
        for core in node["cores"]:
            key = (core["numa_node"], core["package_id"], core["core_id"])
            core_siblings[key] = set(core["logical_cpus"])
            all_cores.append(core)
    return core_siblings, all_cores


def eligible_cores_under(all_cores: list[dict], mask: set[int],
                         online: set[int]) -> list[dict]:
    out = []
    for core in all_cores:
        sib = set(core["logical_cpus"])
        if sib <= online and sib <= mask:
            out.append(core)
    out.sort(key=lambda c: (c["numa_node"], c["package_id"], c["core_id"]))
    return out


def find_bench_workers() -> list[str]:
    try:
        out = subprocess.run(["pgrep", "-af", "app.bench_worker"],
                             capture_output=True, text=True, timeout=5)
        if out.returncode == 0:
            return [ln for ln in out.stdout.splitlines()
                    if "verify_dynamic_mask" not in ln]
        return []
    except FileNotFoundError:
        return []
    except Exception as exc:  # pragma: no cover
        return [f"<pgrep error: {exc!r}>"]


# --------------------------------------------------------------------------- #
# scenarios
# --------------------------------------------------------------------------- #
def scenario_s1_narrow_before_go(client: Client, pid: int, rep: Report,
                                 mask0: set[int], all_cores: list[dict],
                                 online: set[int]) -> set[int]:
    print("\n== S1. 开跑前用 taskset 缩窄掩码 -> 中止本次启动并为同一作业按当前掩码改派 ==")
    elig0 = eligible_cores_under(all_cores, mask0, online)
    rep.check("初始掩码下至少有 2 个完整整核（可构造移出一个核的场景）",
              len(elig0) >= 2, f"eligible={len(elig0)} mask={format_cpu_list(mask0)}")
    if len(elig0) < 2:
        return mask0

    st, job = client.request("POST", "/jobs",
                              {"duration_seconds": 3.0, "physical_cores": 1,
                               "name": "dyn-S1-narrow-before-go"})
    rep.check("S1 作业提交 201", st == 201 and bool(job.get("id")), f"status={st}")
    jid = job["id"]

    bound_job = wait_for_event(client, jid, "affinity_bound", timeout=15.0)
    names = event_names(bound_job)
    rep.check("S1 已完成绑核与回读校验（affinity_bound）",
              "affinity_bound" in names, f"state={bound_job.get('state')} events={names}")
    first_cpus = set(bound_job.get("bound_cpus") or [])
    first_cores = bound_job.get("allocated_cores") or []
    rep.check("S1 首次派工领到 1 个整核（其全部兄弟 CPU）",
              len(first_cores) == 1 and bool(first_cpus),
              f"cores={first_cores} bound={sorted(first_cpus)}")

    # New mask = every currently-eligible whole core EXCEPT the one first
    # leased.  This removes the leased core from the service mask while leaving
    # at least one valid whole core for the redispatch.
    first_key = {
        (c["numa_node"], c["package_id"], c["core_id"]) for c in first_cores
    }
    m1: set[int] = set()
    for core in elig0:
        key = (core["numa_node"], core["package_id"], core["core_id"])
        if key not in first_key:
            m1.update(core["logical_cpus"])
    rep.check("构造的新掩码仍包含至少 1 个完整整核且不含首次所领核",
              bool(m1) and first_cpus.isdisjoint(m1)
              and any(set(c["logical_cpus"]) <= m1 for c in elig0 if
                      (c["numa_node"], c["package_id"], c["core_id"]) not in first_key),
              f"M1={format_cpu_list(m1)} first={sorted(first_cpus)}")

    actual = taskset_set_mask(pid, m1)
    print(f"  >> taskset narrowed server pid={pid}: {format_cpu_list(mask0)} -> "
          f"{format_cpu_list(actual)}")
    rep.check("taskset 已把服务进程掩码改为 M1 并回读一致", actual == m1,
              f"readback={format_cpu_list(actual)}")

    done = wait_released(client, jid, expected_release_events=2, timeout=120.0)
    names = event_names(done)
    rep.check("S1 同一作业终态 succeeded（改派后跑通）",
              done.get("state") == "succeeded",
              f"state={done.get('state')} reason={done.get('failure_reason')} events={names}")
    rep.check("S1 改派作业 ops_per_second > 0",
              isinstance(done.get("ops_per_second"), (int, float))
              and done["ops_per_second"] > 0,
              f"ops/s={done.get('ops_per_second')}")
    rep.check("S1 事件链含 mask_check_failed 与 mask_redispatch_queued",
              "mask_check_failed" in names and "mask_redispatch_queued" in names,
              f"events={names}")

    alloc_events = [e for e in done["events"] if e["event"] == "cores_allocated"]
    rep.check("S1 共发生两次派工（首次中止 + 同作业改派）",
              len(alloc_events) == 2, f"cores_allocated count={len(alloc_events)}")
    if len(alloc_events) == 2:
        a0 = set(alloc_events[0]["detail"].get("bound_cpus", []))
        a1 = set(alloc_events[1]["detail"].get("bound_cpus", []))
        rep.check("S1 首次租约正是开跑前被移出掩码的核",
                  a0 == first_cpus == set(alloc_events[0]["detail"]["cores"][0]["logical_cpus"])
                  if alloc_events[0]["detail"].get("cores") else a0 == first_cpus,
                  f"first_alloc={sorted(a0)} observed_at_bind={sorted(first_cpus)}")
        rep.check("S1 改派核全部位于新掩码 M1 内且为完整兄弟集合",
                  bool(a1) and a1 <= m1
                  and any(set(c["logical_cpus"]) == a1 for c in all_cores),
                  f"redispatch_bound={sorted(a1)} M1={format_cpu_list(m1)}")
        rep.check("S1 改派核与首次被撤回的核不相交", a0.isdisjoint(a1),
                  f"first={sorted(a0)} second={sorted(a1)}")
    final_bound = set(done.get("bound_cpus") or [])
    rep.check("S1 作业最终 bound_cpus 等于改派租约且在 M1 内",
              final_bound <= m1 and bool(final_bound),
              f"final_bound={sorted(final_bound)} M1={format_cpu_list(m1)}")

    fail_detail = next((e["detail"] for e in done["events"]
                        if e["event"] == "mask_check_failed"), {})
    rep.check("S1 mask_check_failed 明细记录当前掩码与缺失 CPU",
              set(fail_detail.get("current_service_affinity", [])) == m1
              and set(fail_detail.get("leased_bound_cpus", [])) == first_cpus
              and bool(fail_detail.get("invalid_cores")),
              json.dumps(fail_detail, ensure_ascii=False)[:400])

    # Ordering: check -> reap -> release(old) -> requeue -> new allocation -> GO.
    try:
        i_check = names.index("mask_check_failed")
        i_reap = names.index("child_reaped")
        i_rel = names.index("cores_released")
        i_queue = names.index("mask_redispatch_queued")
        i_alloc2 = names.index("cores_allocated", i_queue)
        i_gate = names.index("start_gate_opened")
        order_ok = (i_check < i_reap <= i_rel < i_queue < i_alloc2 < i_gate)
        rep.check("S1 事件顺序：掩码复核失败→回收→释放→重新排队→新派工→开闸",
                  order_ok, f"indices check={i_check} reap={i_reap} rel={i_rel} "
                            f"queue={i_queue} alloc2={i_alloc2} gate={i_gate}")
        rep.check("S1 被中止的首次尝试未开闸，全程仅一次 start_gate_opened",
                  names.count("start_gate_opened") == 1,
                  f"gate_count={names.count('start_gate_opened')}")
    except ValueError as exc:
        rep.check("S1 事件顺序断言（事件齐全）", False, repr(exc))

    time.sleep(0.5)
    leftovers = find_bench_workers()
    rep.check("S1 结束后无残留 app.bench_worker 进程", not leftovers,
              f"leftovers={leftovers[:5]}")

    # Restore the original mask for S2.
    taskset_set_mask(pid, mask0)
    t = client.topology()
    rep.check("S1 后恢复初始掩码且拓扑视图即时反映",
              set(t["service_affinity_cpus"]) == mask0,
              f"topo_affinity={format_cpu_list(t['service_affinity_cpus'])}")
    return mask0


def scenario_s2_hold_churn(client: Client, pid: int, rep: Report,
                           mask0: set[int], all_cores: list[dict],
                           online: set[int]) -> None:
    print("\n== S2. 占核期间移出再恢复掩码：在跑作业跑完，占核回收前不可复用，其他作业照跑 ==")
    # Wait until the pool is fully restored before starting the holder.
    e0 = len(eligible_cores_under(all_cores, mask0, online))
    deadline = time.time() + 20
    t = client.topology()
    while time.time() < deadline and sum(
        n["free_whole_cores"] for n in t["nodes"]
    ) != e0:
        time.sleep(0.2)
        t = client.topology()
    rep.check("S2 开始前空闲整核恢复为初始可分配数 E0",
              sum(n["free_whole_cores"] for n in t["nodes"]) == e0,
              f"free={sum(n['free_whole_cores'] for n in t['nodes'])} E0={e0}")

    # Long holder: 2 whole cores for 20s, so it is still running when the mask
    # is removed AND restored later in this scenario.
    st, h = client.request("POST", "/jobs",
                           {"duration_seconds": 20.0, "physical_cores": 2,
                            "name": "dyn-S2-holder-churn"})
    rep.check("S2 持有者作业提交 201", st == 201, f"status={st}")
    hid = h["id"]
    hj = wait_for_event(client, hid, "start_gate_opened", timeout=15.0)
    h_cpus = set(hj.get("bound_cpus") or [])
    h_keys = {
        (c["numa_node"], c["package_id"], c["core_id"])
        for c in (hj.get("allocated_cores") or [])
    }
    rep.check("S2 持有者已开跑并领到 2 个整核",
              hj.get("state") in ("running", "starting") and len(h_keys) == 2
              and len(h_cpus) == 4,
              f"state={hj.get('state')} bound={sorted(h_cpus)} keys={sorted(h_keys)}")
    if not h_cpus:
        return

    # Remove the holder's cores from the mask while it is running.
    m_removed = mask0 - h_cpus
    removed_cores = eligible_cores_under(all_cores, m_removed, online)
    e_removed = len(removed_cores)
    taskset_set_mask(pid, m_removed)
    print(f"  >> taskset removed holder cores from mask: now {format_cpu_list(m_removed)}"
          f" ({e_removed} whole cores remain eligible)")
    deadline = time.time() + 10
    t = client.topology()
    while time.time() < deadline and set(t["service_affinity_cpus"]) != m_removed:
        time.sleep(0.1)
        t = client.topology()
    rep.check("S2 拓扑视图已反映移出持有者核后的掩码",
              set(t["service_affinity_cpus"]) == m_removed,
              f"affinity={format_cpu_list(t['service_affinity_cpus'])}")

    # Other job O: requests 2 whole cores and must start immediately on free
    # cores of the remaining eligible pool, disjoint from the holder.  It runs
    # long enough (4s) to create the queueing window for W below.
    st, o = client.request("POST", "/jobs",
                           {"duration_seconds": 4.0, "physical_cores": 2,
                            "name": "dyn-S2-other"})
    oid = o["id"]
    oj = wait_for_event(client, oid, "start_gate_opened", timeout=15.0)
    o_cpus = set(oj.get("bound_cpus") or [])
    o_keys = {
        (c["numa_node"], c["package_id"], c["core_id"])
        for c in (oj.get("allocated_cores") or [])
    }
    rep.check("S2 移出掩码期间，其他 2 核作业 O 正常开跑且绑定在新掩码内",
              oj.get("state") in ("running", "starting") and o_cpus <= m_removed
              and h_cpus.isdisjoint(o_cpus) and h_keys.isdisjoint(o_keys),
              f"state={oj.get('state')} other_bound={sorted(o_cpus)} "
              f"holder={sorted(h_cpus)} mask={format_cpu_list(m_removed)}")

    # Waiter W requests ALL whole cores assembleable under M_removed.  O holds
    # 2 of them, so only e_removed-2 are free -> capacity exists but no enough
    # FREE cores -> W must be observed queued and only start after O releases.
    st, w = client.request("POST", "/jobs",
                           {"duration_seconds": 1.5, "physical_cores": e_removed,
                            "name": "dyn-S2-waiter-all"})
    wid = w["id"]
    rep.check(f"S2 全量等待作业 W 提交 201（请求 {e_removed} 核=当前掩码可凑容量）",
              st == 201, f"status={st}")
    saw_queued = False
    t0 = time.time()
    while time.time() - t0 < 6.0:
        wj = client.job(wid)
        if wj.get("state") == "queued":
            saw_queued = True
            break
        if wj.get("state") in TERMINAL:
            break
        time.sleep(0.02)
    rep.check("S2 容量凑得齐但眼下空核不足时 W 采样到 queued 继续排队",
              saw_queued, f"saw_queued={saw_queued}（O 仍占 2 个整核时提交 W）")

    o_done = wait_released(client, oid, expected_release_events=1, timeout=90.0)
    rep.check("S2 其他作业 O 正常 succeeded 且 ops>0",
              o_done.get("state") == "succeeded" and (o_done.get("ops_per_second") or 0) > 0,
              f"state={o_done.get('state')} reason={o_done.get('failure_reason')} "
              f"ops={o_done.get('ops_per_second')} bound={o_done.get('bound_cpus')}")

    w_done = wait_released(client, wid, expected_release_events=1, timeout=90.0)
    w_cpus = set(w_done.get("bound_cpus") or [])
    rep.check("S2 W 在 O 释放后拿到当前掩码全部整核并 succeeded",
              w_done.get("state") == "succeeded" and (w_done.get("ops_per_second") or 0) > 0
              and w_cpus == m_removed,
              f"state={w_done.get('state')} bound={sorted(w_cpus)} "
              f"expected={format_cpu_list(m_removed)} reason={w_done.get('failure_reason')}")
    rep.check("S2 W 与持有者 H 不相交（H 的核从未被复用）",
              h_cpus.isdisjoint(w_cpus),
              f"holder={sorted(h_cpus)} waiter={sorted(w_cpus)}")

    # Add the holder's cores BACK to the mask while H is still running.  By
    # now O/W have fully released; only H occupies its original 2 cores.
    h_now = client.job(hid)
    h_still_active = h_now.get("state") in ("starting", "running")
    taskset_set_mask(pid, mask0)
    print(f"  >> taskset restored full mask {format_cpu_list(mask0)} while holder "
          f"state={h_now.get('state')}")
    deadline = time.time() + 10
    t = client.topology()
    while time.time() < deadline and set(t["service_affinity_cpus"]) != mask0:
        time.sleep(0.1)
        t = client.topology()
    free_total = sum(n["free_whole_cores"] for n in t["nodes"])
    rep.check("S2 掩码恢复后拓扑即时回到全掩码",
              set(t["service_affinity_cpus"]) == mask0,
              f"affinity={format_cpu_list(t['service_affinity_cpus'])}")
    if h_still_active:
        rep.check("S2 掩码加回时持有者 H 仍在运行；其 2 核未被提前复用"
                  "（空闲整核 = E0-2）",
                  free_total == e0 - 2,
                  f"free_total={free_total} expected={e0 - 2} H_state={h_now.get('state')}")
    else:
        rep.check("S2 掩码加回时持有者 H 仍在运行（时序窗口）", False,
                  f"H already {h_now.get('state')}")

    hdone = wait_released(client, hid, expected_release_events=1, timeout=60.0)
    rep.check("S2 持有者 H 贯穿掩码移出/恢复后正常 succeeded（已开跑作业可跑完）",
              hdone.get("state") == "succeeded" and (hdone.get("ops_per_second") or 0) > 0,
              f"state={hdone.get('state')} reason={hdone.get('failure_reason')}")
    rep.check("S2 持有者最终绑定仍是最初的整核集合（未受掩码变化影响）",
              set(hdone.get("bound_cpus") or []) == h_cpus,
              f"final={sorted(hdone.get('bound_cpus') or [])} original={sorted(h_cpus)}")

    deadline = time.time() + 20
    t = client.topology()
    while time.time() < deadline:
        t = client.topology()
        if sum(n["free_whole_cores"] for n in t["nodes"]) == e0:
            break
        time.sleep(0.2)
    free_total = sum(n["free_whole_cores"] for n in t["nodes"])
    rep.check("S2 持有者子进程回收、租约释放后空闲整核恢复为 E0",
              free_total == e0, f"free_total={free_total} E0={e0}")

    time.sleep(1.0)
    leftovers = find_bench_workers()
    rep.check("S2 结束后无残留 app.bench_worker 进程", not leftovers,
              f"leftovers={leftovers[:5]}")


def scenario_s3_capacity_failure(client: Client, pid: int, rep: Report,
                                 mask0: set[int]) -> None:
    print("\n== S3. 运行时掩码凑不齐所需整核 -> 作业 failed 并说明原因 ==")
    # Split siblings: one logical CPU per physical core -> zero whole cores.
    split_mask = {c for c in mask0 if c % 2 == 0}
    taskset_set_mask(pid, split_mask)
    deadline = time.time() + 10
    t = client.topology()
    while time.time() < deadline and set(t["service_affinity_cpus"]) != split_mask:
        time.sleep(0.1)
        t = client.topology()
    rep.check("S3 分裂兄弟掩码（每核只放一个线程）已生效，eligible=0",
              t["eligible_whole_core_total"] == 0,
              f"mask={format_cpu_list(split_mask)} eligible={t['eligible_whole_core_total']}")

    st, j = client.request("POST", "/jobs",
                           {"duration_seconds": 1.0, "physical_cores": 1,
                            "name": "dyn-S3-split"})
    done = wait_terminal(client, j["id"], timeout=30.0)
    reason = done.get("failure_reason") or ""
    rep.check("S3 零整核掩码下 1 核作业终态 failed",
              st == 201 and done.get("state") == "failed",
              f"status={st} state={done.get('state')}")
    rep.check("S3 失败原因说明当前掩码下各节点可凑整核数 {0: 0}",
              "整核" in reason and "{0: 0}" in reason, reason[:300])
    rep.check("S3 被拒作业未绑定任何 CPU", not done.get("bound_cpus"),
              f"bound={done.get('bound_cpus')}")

    # Only one whole core available; request two -> fail with {0: 1}.
    one_core_mask = {0, 1} if {0, 1} <= mask0 else sorted(mask0)[:2]
    taskset_set_mask(pid, set(one_core_mask))
    deadline = time.time() + 10
    t = client.topology()
    while time.time() < deadline and set(t["service_affinity_cpus"]) != set(one_core_mask):
        time.sleep(0.1)
        t = client.topology()
    st, j2 = client.request("POST", "/jobs",
                            {"duration_seconds": 1.0, "physical_cores": 2,
                             "name": "dyn-S3-one-core"})
    done2 = wait_terminal(client, j2["id"], timeout=30.0)
    reason2 = done2.get("failure_reason") or ""
    rep.check("S3 仅 1 个整核的掩码下申请 2 核 -> failed 且原因含 {0: 1}",
              done2.get("state") == "failed" and "{0: 1}" in reason2,
              f"state={done2.get('state')} reason={reason2[:300]}")

    # Restore and run a final probe to prove the service is healthy again.
    taskset_set_mask(pid, mask0)
    st, p = client.request("POST", "/jobs",
                          {"duration_seconds": 1.0, "physical_cores": 1,
                           "name": "dyn-S3-restore-probe"})
    pdone = wait_released(client, p["id"], timeout=60.0)
    rep.check("S3 恢复全掩码后探针作业 succeeded（服务恢复正常派工）",
              pdone.get("state") == "succeeded" and (pdone.get("ops_per_second") or 0) > 0,
              f"state={pdone.get('state')} ops={pdone.get('ops_per_second')} "
              f"bound={pdone.get('bound_cpus')} reason={pdone.get('failure_reason')}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8030")
    ap.add_argument("--server-pid", type=int, required=True,
                    help="PID of the uvicorn service process to taskset")
    ap.add_argument("--report", default=None)
    args = ap.parse_args()

    client = Client(args.base_url)
    rep = Report()
    health = client.wait_health()
    print(f"Dynamic-mask verification against {args.base_url} "
          f"(server pid={args.server_pid}, python {sys.version.split()[0]})")
    print(f"health: {json.dumps(health, ensure_ascii=False)}")

    mask0 = taskset_get_mask(args.server_pid)
    print(f"service pid {args.server_pid} initial affinity: {format_cpu_list(mask0)}")
    try:
        tv = subprocess.run(["taskset", "--version"], capture_output=True,
                            text=True, timeout=5)
        print(f"taskset: {tv.stdout.strip() or tv.stderr.strip()}")
    except Exception:
        pass

    topo = client.topology()
    online = set(topo["online_cpus"])
    _core_map, all_cores = topology_maps(topo)
    print(f"topology: online={format_cpu_list(online)} "
          f"affinity={format_cpu_list(topo['service_affinity_cpus'])} "
          f"eligible_total={topo['eligible_whole_core_total']} "
          f"nodes={[n['numa_node'] for n in topo['nodes']]}")
    for node in topo["nodes"]:
        print(f"  NUMA{node['numa_node']}: physical_cores={node['physical_cores']} "
              f"eligible={node['eligible_whole_cores']} free={node['free_whole_cores']}")
        for core in node["cores"]:
            print(f"    - pkg{core['package_id']} core{core['core_id']} "
                  f"cpus=[{format_cpu_list(core['logical_cpus'])}]")

    if not mask0 or not online:
        rep.check("获取服务掩码与在线 CPU", False, f"mask0={mask0} online={online}")
    else:
        rep.check("获取服务进程当前掩码与拓扑", True,
                  f"mask={format_cpu_list(mask0)} online={len(online)} cpus")

    try:
        scenario_s1_narrow_before_go(client, args.server_pid, rep,
                                     mask0, all_cores, online)
        scenario_s2_hold_churn(client, args.server_pid, rep,
                               mask0, all_cores, online)
        scenario_s3_capacity_failure(client, args.server_pid, rep, mask0)
    except Exception as exc:
        rep.check("场景执行未抛异常", False, repr(exc))
        import traceback
        traceback.print_exc()
    finally:
        # Always put the service mask back to the original set.
        try:
            taskset_set_mask(args.server_pid, mask0)
            print(f"\n>> restored server mask to {format_cpu_list(mask0)}")
        except Exception as exc:
            print(f"!! failed to restore mask: {exc!r}", file=sys.stderr)

    passed, failed = rep.summary()
    elapsed = time.time() - rep.started
    print(f"\n{'='*72}\nDYNAMIC MASK VERIFY SUMMARY: {passed} passed, {failed} failed, "
          f"elapsed {elapsed:.1f}s")
    if args.report:
        rp = Path(args.report)
        rp.parent.mkdir(parents=True, exist_ok=True)
        rp.write_text(json.dumps(
            {"base_url": args.base_url, "server_pid": args.server_pid,
             "initial_mask": sorted(mask0), "elapsed_seconds": elapsed,
             "passed": passed, "failed": failed, "checks": rep.checks},
            ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"report written to {args.report}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
