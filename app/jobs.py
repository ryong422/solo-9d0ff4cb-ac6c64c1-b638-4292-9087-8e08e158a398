"""作业进程组管理：启动、暂停(SIGSTOP)、继续(SIGCONT)、超时强杀、进度统计。

关键设计：
- 样例整体以 start_new_session=True 启动，自成一个会话/进程组，pgid == 主进程 pid。
  主进程退出后，残留的子进程仍在这个进程组里，信号按组投递即可全部管住。
- **统一巡检**：只由后台巡检线程扫描 /proc，每轮只遍历一次，生成「进程组 -> 进程列表」
  的全局清单；作业列表/详情只读巡检已发布的清单，不再按作业逐批扫 /proc。
- **采样顺序**：每次巡检开始时分配单调递增的采样序号。批次启动、受理暂停/续跑时，
  记下「下一个采样才是有效采样」的序号；只有序号不小于它的采样才能用于确认已暂停或
  判定整组退出，否则页面把该批进程清单标为「待更新」。终态确定后，迟到的采样一律丢弃。
- 暂停 = 向进程组发 SIGSTOP，然后用**暂停之后开始的有效采样**确认全部存活进程进入 T/t
  状态，才置为 PAUSED 并冻结剩余时限（停止计时）。
- 继续 = 向进程组发 SIGCONT，并用冻结的剩余时限重设截止时间，原进程接着跑；同样只有
  继续之后开始的有效采样才能判定整组退出。
- 独立看门线程只做计时，不扫 /proc：运行中(RUNNING)与暂停确认中(PAUSING)到点即 SIGKILL
  整组，因此巡检再慢也不会拖住超时。
- 巡检扫描在锁外完成，网页的启动/暂停/继续只做信号投递和短临界区操作，慢扫描期间照常可用。
- 终态（已完成/已超时/失败）下，迟到的暂停/继续请求与迟到的采样都不能改动状态。
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
import traceback
import uuid

STATE_RUNNING = "RUNNING"
STATE_PAUSING = "PAUSING"
STATE_PAUSED = "PAUSED"
STATE_COMPLETED = "COMPLETED"
STATE_TIMEOUT = "TIMEOUT"
STATE_FAILED = "FAILED"

TERMINAL_STATES = {STATE_COMPLETED, STATE_TIMEOUT, STATE_FAILED}

STATE_LABELS = {
    STATE_RUNNING: "运行中",
    STATE_PAUSING: "暂停确认中",
    STATE_PAUSED: "已暂停",
    STATE_COMPLETED: "已完成",
    STATE_TIMEOUT: "已超时",
    STATE_FAILED: "失败",
}

_SAMPLE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sample.py")

# /proc/<pid>/stat 中不算存活进程的状态：僵尸 Z、已销毁 X
_DEAD_STATES = ("Z", "X")
# 进程处于停止态
_STOPPED_STATES = ("T", "t")

# 全局扫描计数：每次真正遍历 /proc 进程表都会 +1（无论调用方是谁），
# 用于核对“每轮巡检最多遍历一次、网页刷新不遍历”。
_scan_calls = 0
_scan_calls_lock = threading.Lock()


def scan_calls():
    with _scan_calls_lock:
        return _scan_calls


def _parse_stat(data):
    """解析 /proc/<pid>/stat，返回 (state, pgrp)；格式异常返回 None。"""
    rparen = data.rfind(")")
    if rparen < 0:
        return None
    fields = data[rparen + 2:].split()
    if len(fields) < 3:
        return None
    try:
        pgrp = int(fields[2])
    except ValueError:
        return None
    return fields[0], pgrp


def scan_process_table():
    """一次遍历 /proc，返回 ({pgid: [(pid, state), ...]}, 条目数, stat 读取数)。

    这是整个服务里唯一读取 /proc 进程表的地方。作业数量再多，每轮也只调用一次。
    """
    global _scan_calls
    groups = {}
    entries = 0
    stat_reads = 0
    with _scan_calls_lock:
        _scan_calls += 1
    try:
        names = os.listdir("/proc")
    except OSError:
        return groups, 0, 0
    for name in names:
        if not name.isdigit():
            continue
        entries += 1
        try:
            with open("/proc/%s/stat" % name, "r") as fh:
                data = fh.read()
        except OSError:
            continue
        stat_reads += 1
        parsed = _parse_stat(data)
        if parsed is None:
            continue
        state, pgrp = parsed
        groups.setdefault(pgrp, []).append((int(name), state))
    return groups, entries, stat_reads


def live_processes(procs):
    """从进程列表中取存活进程（排除僵尸 Z / 已销毁 X）。"""
    return [(pid, st) for pid, st in procs if st not in _DEAD_STATES]


def count_outputs(out_dir):
    """已完成的缩略图数（样例先写 .tmp 再 rename，只数正式 .png）。"""
    try:
        return sum(1 for f in os.listdir(out_dir) if f.endswith(".png"))
    except OSError:
        return 0


class _Sample:
    """一轮巡检的采样结果。序号在扫描开始前分配，代表采样的起点。"""

    __slots__ = ("seq", "groups", "entries", "stat_reads",
                 "started_mono", "started_wall", "finished_mono", "finished_wall")

    def __init__(self, seq, groups, entries, stat_reads,
                 started_mono, started_wall, finished_mono, finished_wall):
        self.seq = seq
        self.groups = groups
        self.entries = entries
        self.stat_reads = stat_reads
        self.started_mono = started_mono
        self.started_wall = started_wall
        self.finished_mono = finished_mono
        self.finished_wall = finished_wall

    @property
    def duration(self):
        return self.finished_mono - self.started_mono


class Job:
    def __init__(self, limit, total, workers, delay, out_root,
                 pause_confirm_delay=0.0, required_seq=0):
        self.id = uuid.uuid4().hex[:8]
        self.limit = float(limit)
        self.total = int(total)
        self.workers = int(workers)
        self.delay = float(delay)
        # 测试钩子：模拟"停止确认"耗时，便于复现"暂停确认期间超时"的场景
        self.pause_confirm_delay = max(0.0, float(pause_confirm_delay))
        self.out_dir = os.path.join(out_root, self.id)
        self.state = STATE_RUNNING
        self.message = "作业已创建"
        self.popen = None
        self.pgid = None
        self.created_at = time.time()
        self.ended_at = None
        now = time.monotonic()
        self.deadline = now + self.limit   # PAUSED 时置 None
        self.remaining = None              # PAUSED 时冻结的剩余秒数
        self.pause_confirm_after = None    # pause_confirm_delay 生效的时刻
        self.run_started = now             # 最近一次进入运行态的单调时刻
        self.run_accum = 0.0               # 已累计的运行时长（不含暂停）
        self.pause_count = 0
        self.resume_count = 0

        # ---- 巡检发布的进程清单 ----
        self.processes = []                # 最近一次有效采样的 [(pid, state)]
        self.processes_seq = 0             # 该清单来自哪一轮采样
        self.processes_sampled_at = None   # 采样完成时刻（epoch 秒）
        self.processes_pending = True      # 还没有“操作之后开始”的有效采样
        self.required_seq = int(required_seq)  # 允许使用的最小采样序号

    @property
    def ended(self):
        return self.state in TERMINAL_STATES

    def elapsed_active(self):
        acc = self.run_accum
        if self.run_started is not None:
            acc += time.monotonic() - self.run_started
        return acc

    def live_processes(self):
        return live_processes(self.processes)

    def mark_processes_pending(self, next_seq):
        """操作（启动/暂停/续跑）后，旧清单作废，等操作之后开始的采样。"""
        self.required_seq = int(next_seq)
        self.processes_pending = True

    def current_processes(self):
        """当前可用的进程清单：待更新或已终态时为空，不把旧采样当现值。"""
        if self.ended or self.processes_pending:
            return []
        return sorted(self.processes)


class JobManager:
    def __init__(self, out_root, monitor_interval=0.2, scan_interval=None,
                 scan_delay=0.0):
        self.out_root = os.path.abspath(out_root)
        # 看门线程周期：只做计时/状态推进，不扫 /proc
        self.monitor_interval = max(0.02, float(monitor_interval))
        # 巡检线程周期：每轮最多遍历 /proc 一次
        self.scan_interval = max(0.05, float(
            self.monitor_interval if scan_interval is None else scan_interval))
        # 测试钩子：模拟慢扫描（默认 0），用于验证慢扫描期间的控制与超时
        self.scan_delay = max(0.0, float(scan_delay))
        self.jobs = {}
        self.lock = threading.RLock()
        os.makedirs(self.out_root, exist_ok=True)

        # 采样序号：每轮巡检开始时 +1。操作发生时要求 next_seq = scan_seq + 1，
        # 于是“本轮已经开始、但操作之后才结束”的采样不会被用于确认该操作。
        self._scan_seq = 0
        self._scanning = False
        self._round_started_at = None
        self._stats = {
            "scan_rounds": 0,          # 开始的巡检轮数（含正在进行的一轮）
            "scan_completed": 0,       # 已发布结果的巡检轮数
            "proc_traversals": 0,      # 遍历 /proc 目录的次数（每轮至多 1 次）
            "stat_reads": 0,           # 累计读取 /proc/<pid>/stat 的次数
            "published_samples": 0,    # 成功发布给作业的采样份数
            "last_scan": None,
        }

        self._stop = threading.Event()
        self._inspector = threading.Thread(
            target=self._inspector_loop, name="proc-inspector", daemon=True)
        self._watchdog = threading.Thread(
            target=self._watchdog_loop, name="job-watchdog", daemon=True)
        self._inspector.start()
        self._watchdog.start()

    # ---------------- 对外操作 ----------------
    def start_job(self, limit, total, workers, delay, pause_confirm_delay=0.0):
        with self.lock:
            # 新批次只能用本轮巡检之后开始的采样
            job = Job(limit, total, workers, delay, self.out_root,
                      pause_confirm_delay, required_seq=self._scan_seq + 1)
            self.jobs[job.id] = job
            os.makedirs(job.out_dir, exist_ok=True)
            cmd = [sys.executable, _SAMPLE,
                   "--out", job.out_dir,
                   "--total", str(job.total),
                   "--workers", str(job.workers),
                   "--delay", str(job.delay)]
            try:
                log = open(os.path.join(job.out_dir, "sample.log"), "ab")
                # start_new_session=True：样例整体成为新会话/新进程组，pgid == 主进程 pid
                popen = subprocess.Popen(
                    cmd, stdout=log, stderr=subprocess.STDOUT,
                    stdin=subprocess.DEVNULL, start_new_session=True)
                log.close()
            except OSError as exc:
                job.state = STATE_FAILED
                job.message = "启动失败：%s" % exc
                job.ended_at = time.time()
                job.deadline = None
                job.run_started = None
                job.processes = []
                job.processes_pending = False
                return job
            job.popen = popen
            job.pgid = popen.pid
            job.state = STATE_RUNNING
            job.message = "运行中（主进程 pid=%d，进程组 pgid=%d）" % (popen.pid, popen.pid)
            return job

    def pause(self, job_id):
        """请求暂停。仅 RUNNING 受理；终态/其他状态一律不改动结果。"""
        with self.lock:
            job = self.jobs.get(job_id)
            if job is None:
                return None, False, "作业不存在"
            if job.ended:
                return job, False, "作业已结束（%s），迟到的暂停请求已忽略" % STATE_LABELS[job.state]
            if job.state != STATE_RUNNING:
                return job, False, "当前状态为「%s」，暂停请求已忽略" % STATE_LABELS[job.state]
            if time.monotonic() >= job.deadline:
                self._timeout(job)
                return job, False, "暂停请求到达时时限已到，作业按超时处理"
            try:
                os.killpg(job.pgid, signal.SIGSTOP)
            except ProcessLookupError:
                self._finalize_natural(job)
                return job, False, "进程组已退出，按结束处理"
            job.state = STATE_PAUSING
            job.pause_confirm_after = time.monotonic() + job.pause_confirm_delay
            # 只有 SIGSTOP 之后开始的采样才能确认“已暂停”
            job.mark_processes_pending(self._scan_seq + 1)
            job.message = "已向进程组发送 SIGSTOP，等待有效采样确认全部存活进程停住…"
            return job, True, "暂停请求已受理，等待进程停住"

    def resume(self, job_id):
        """请求继续。仅 PAUSED 受理；用冻结的剩余时限重设截止时间，原进程接着跑。"""
        with self.lock:
            job = self.jobs.get(job_id)
            if job is None:
                return None, False, "作业不存在"
            if job.ended:
                return job, False, "作业已结束（%s），迟到的继续请求已忽略" % STATE_LABELS[job.state]
            if job.state != STATE_PAUSED:
                return job, False, "当前状态为「%s」，继续请求已忽略" % STATE_LABELS[job.state]
            try:
                os.killpg(job.pgid, signal.SIGCONT)
            except ProcessLookupError:
                self._finalize_natural(job)
                return job, False, "进程组已退出，按结束处理"
            now = time.monotonic()
            job.deadline = now + (job.remaining or 0.0)
            job.remaining = None
            job.run_started = now
            job.state = STATE_RUNNING
            job.resume_count += 1
            # 只有 SIGCONT 之后开始的采样才能判定整组退出
            job.mark_processes_pending(self._scan_seq + 1)
            job.message = "已继续，按剩余时限 %.1fs 接着跑" % (job.deadline - now)
            return job, True, "已继续"

    def get(self, job_id):
        with self.lock:
            return self.jobs.get(job_id)

    def job_snapshot(self, job):
        """在锁内生成快照，避免与巡检线程发布清单时读到半新半旧的数据。"""
        with self.lock:
            return snapshot(job)

    def all_jobs(self):
        with self.lock:
            return sorted(self.jobs.values(), key=lambda j: j.created_at)

    def inspector_info(self):
        """巡检统计，用于网页/测试核对扫描次数。"""
        with self.lock:
            info = dict(self._stats)
            if info["last_scan"] is not None:
                info["last_scan"] = dict(info["last_scan"])
            info.update({
                "scan_interval": self.scan_interval,
                "scan_delay": self.scan_delay,
                "watch_interval": self.monitor_interval,
                "scan_seq": self._scan_seq,
                "scanning": self._scanning,
                "round_started_at": self._round_started_at,
                "scan_calls": scan_calls(),
                "tracked_jobs": len(self.jobs),
                "active_jobs": sum(1 for j in self.jobs.values() if not j.ended),
            })
            return info

    def stop(self):
        self._stop.set()
        self._inspector.join(timeout=2.0)
        self._watchdog.join(timeout=2.0)

    # ---------------- 巡检线程 ----------------
    def _inspector_loop(self):
        """每轮：分配序号 -> 锁外遍历一次 /proc -> 锁内发布清单并推进状态。"""
        while not self._stop.is_set():
            round_start = time.monotonic()
            with self.lock:
                self._scan_seq += 1
                seq = self._scan_seq
                self._scanning = True
                self._round_started_at = round_start
                self._stats["scan_rounds"] += 1
            started_wall = time.time()
            try:
                # 测试钩子：模拟慢速 /proc 扫描。序号已在上面分配，整轮从此刻开始，
                # 因此操作后必须等下一轮采样才能确认；这里不持锁，网页操作照常。
                if self.scan_delay:
                    self._stop.wait(self.scan_delay)
                calls_before = scan_calls()
                groups, entries, stat_reads = scan_process_table()
                with self.lock:
                    # 每轮真正遍历 /proc 恰好一次
                    self._stats["proc_traversals"] += scan_calls() - calls_before
                    self._stats["stat_reads"] += stat_reads
                finished_mono = time.monotonic()
                sample = _Sample(seq, groups, entries, stat_reads,
                                 round_start, started_wall, finished_mono, time.time())
                with self.lock:
                    self._stats["scan_completed"] += 1
                self._publish_sample(sample)
            except Exception:
                traceback.print_exc()
            finally:
                with self.lock:
                    self._scanning = False
            elapsed = time.monotonic() - round_start
            self._stop.wait(max(0.0, self.scan_interval - elapsed))

    def _publish_sample(self, sample):
        """把一轮采样发布给所有作业；序号早于操作要求的一律不采用。"""
        published = 0
        with self.lock:
            # 取锁后再读时间：暂停确认要按“发布时刻”冻结剩余时限
            now = time.monotonic()
            for job in list(self.jobs.values()):
                if job.ended:
                    # 终态一旦确定，迟到的采样不得改写
                    continue
                if job.pgid is None:
                    continue
                if sample.seq < job.required_seq:
                    # 采样在操作之前就开始了，不能用于确认该操作之后的状态
                    continue
                if sample.seq <= job.processes_seq:
                    # 已经有更新的采样，旧采样不得回写
                    continue
                job.processes = sorted(sample.groups.get(job.pgid, []))
                job.processes_seq = sample.seq
                job.processes_sampled_at = sample.finished_wall
                job.processes_pending = False
                published += 1
            self._stats["published_samples"] += published
            self._stats["last_scan"] = {
                "seq": sample.seq,
                "started_at": sample.started_wall,
                "finished_at": sample.finished_wall,
                "duration": round(sample.duration, 4),
                "entries": sample.entries,
                "stat_reads": sample.stat_reads,
                "groups": len(sample.groups),
                "published": published,
            }
            # 新采样可能让某个作业确认暂停/自然退出
            self._evaluate_all(now)

    # ---------------- 看门线程 ----------------
    def _watchdog_loop(self):
        """只做计时与状态推进，不扫 /proc。

        与巡检线程解耦，因此即使一轮 /proc 扫描很慢，RUNNING/PAUSING 的作业
        到点仍会在这里被强杀并标记超时。
        """
        while not self._stop.is_set():
            self._reap_zombies()
            with self.lock:
                self._evaluate_all(time.monotonic())
            self._stop.wait(self.monitor_interval)

    def _reap_zombies(self):
        """回收被 reparent 到本进程的孤儿。

        样例主进程先退出后，它的 worker 子进程会被 reparent 到 PID 1；
        容器里若本进程就是 PID 1，这些孤儿最终要由我们 wait 掉，否则积累僵尸。
        """
        while True:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
            except (ChildProcessError, OSError):
                return
            if pid <= 0:
                return

    def _evaluate_all(self, now):
        for job in list(self.jobs.values()):
            try:
                self._evaluate(job, now)
            except Exception:
                traceback.print_exc()

    def _evaluate(self, job, now):
        if job.ended:
            return
        # 运行中或等待确认暂停时，时限一到就结束整组并报超时。
        # 这条不依赖任何采样，所以巡检再慢也不会漏掉超时。
        if job.state in (STATE_RUNNING, STATE_PAUSING):
            if job.deadline is not None and now >= job.deadline:
                self._timeout(job)
                return
        # 有效采样发布后会清掉 pending；这里再校验一次序号，双保险。
        # 没有“操作之后开始”的采样，既不能确认暂停，也不能判定整组退出。
        if job.processes_pending or job.processes_seq < job.required_seq:
            return
        live = job.live_processes()
        if job.state == STATE_RUNNING:
            if not live:
                self._finalize_natural(job)
        elif job.state == STATE_PAUSING:
            if not live:
                # 暂停确认期间进程组自己退出了，按自然结束处理
                self._finalize_natural(job)
                return
            all_stopped = all(st in _STOPPED_STATES for _, st in live)
            if all_stopped and now >= (job.pause_confirm_after or 0):
                # 全部存活进程都停住了：置已暂停并停止计时
                job.remaining = max(0.0, job.deadline - now)
                job.deadline = None
                job.run_accum += now - job.run_started
                job.run_started = None
                job.state = STATE_PAUSED
                job.pause_count += 1
                job.message = "全部存活进程已停住，计时已暂停（剩余 %.1fs）" % job.remaining

    def _timeout(self, job):
        try:
            os.killpg(job.pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        self._close(job, STATE_TIMEOUT,
                    "运行时限 %.0fs 已到，已强杀整个进程组" % job.limit)

    def _finalize_natural(self, job):
        done = count_outputs(job.out_dir)
        if done >= job.total:
            self._close(job, STATE_COMPLETED, "全部 %d 张缩略图已生成" % done)
        else:
            self._close(job, STATE_FAILED,
                        "进程组提前退出，仅完成 %d/%d" % (done, job.total))

    def _close(self, job, state, message):
        if job.run_started is not None:
            job.run_accum += time.monotonic() - job.run_started
            job.run_started = None
        job.deadline = None
        job.state = state
        job.message = message
        job.ended_at = time.time()
        # 终态后不再展示进程，也不再接受任何迟到采样
        job.processes = []
        job.processes_pending = False
        job.required_seq = self._scan_seq + 1


def snapshot(job):
    """给 API/页面用的作业状态快照，只读巡检已发布的进程清单，不扫 /proc。"""
    if job.state in (STATE_RUNNING, STATE_PAUSING) and job.deadline is not None:
        remaining = max(0.0, job.deadline - time.monotonic())
    elif job.state == STATE_PAUSED:
        remaining = job.remaining
    else:
        remaining = None
    return {
        "id": job.id,
        "state": job.state,
        "state_label": STATE_LABELS[job.state],
        "ended": job.ended,
        "done": count_outputs(job.out_dir),
        "total": job.total,
        "limit": job.limit,
        "remaining": remaining,
        "elapsed_active": round(job.elapsed_active(), 2),
        "workers": job.workers,
        "delay": job.delay,
        "pgid": job.pgid,
        # 只有当采样是“操作之后开始的有效采样”时才返回清单；
        # 待更新时 processes 为空、processes_pending=true，页面显示「待更新」。
        "processes": [{"pid": p, "state": s} for p, s in job.current_processes()],
        "processes_pending": bool(job.processes_pending),
        "processes_last_count": len(job.processes),
        "processes_sample_seq": job.processes_seq,
        "processes_required_seq": job.required_seq,
        "processes_sampled_at": job.processes_sampled_at,
        "message": job.message,
        "created_at": job.created_at,
        "ended_at": job.ended_at,
        "pause_count": job.pause_count,
        "resume_count": job.resume_count,
        "out_dir": job.out_dir,
    }
