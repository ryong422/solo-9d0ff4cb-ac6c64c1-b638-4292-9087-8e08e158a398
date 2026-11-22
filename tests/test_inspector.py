#!/usr/bin/env python3
"""单元测试：统一巡检的采样规则，不启动真实样例进程。

覆盖：
- 每轮巡检只遍历 /proc 一次，扫描次数与作业数无关；
- 操作（启动/暂停/续跑）之前开始的采样不能用于确认该操作，页面标“待更新”；
- 操作之后开始的采样才能确认已暂停 / 判定整组退出；
- 终态一旦确定，迟到采样与迟到操作都不能改写；
- 慢扫描期间 pause/resume/snapshot 不等扫描锁，超时由看门线程保证。

用法：python3 tests/test_inspector.py
"""
import os
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "app"))

import jobs as jobsmod  # noqa: E402


class FakeClock:
    pass


class InspectorTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="inspector-test-")

    def make_manager(self, scan_interval=0.05, scan_delay=0.0, watch=0.02):
        return jobsmod.JobManager(self.tmp, monitor_interval=watch,
                                  scan_interval=scan_interval, scan_delay=scan_delay)

    def wait_until(self, pred, timeout=3.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if pred():
                return True
            time.sleep(0.01)
        return pred()

    def test_scan_once_per_round_and_independent_of_jobs(self):
        mgr = self.make_manager(scan_interval=0.05)
        try:
            time.sleep(0.4)
            info0 = mgr.inspector_info()
            calls0 = info0["scan_calls"]
            traversals0 = info0["proc_traversals"]
            completed0 = info0["scan_completed"]
            for _ in range(5):
                mgr.start_job(30, 1000, 2, 5.0)
            time.sleep(1.0)
            info = mgr.inspector_info()
            calls = info["scan_calls"] - calls0
            traversals = info["proc_traversals"] - traversals0
            completed = info["scan_completed"] - completed0
            # 一次遍历 /proc 对应一轮完成的巡检；测量时可能撞上进行中的一轮
            # （已开始扫表、尚未发布），因此允许 1 次在途。
            self.assertIn(calls - traversals, (0, 1),
                          "遍历次数应等于实际扫表调用（允许 1 次在途）："
                          "calls=%d traversals=%d" % (calls, traversals))
            self.assertIn(calls - completed, (0, 1),
                          "完成轮数应等于遍历次数（允许一轮进行中）：completed=%d calls=%d"
                          % (completed, calls))
            # 5 批在跑不应放大扫描次数（每轮一次，而不是每批一次）
            self.assertLessEqual(calls, 40, "1s/50ms 最多约 20 轮，实际 %d" % calls)
            # 页面刷新（快照）不扫 /proc
            before = jobsmod.scan_calls()
            for job in mgr.all_jobs():
                mgr.job_snapshot(job)
            self.assertEqual(jobsmod.scan_calls(), before, "快照不应扫 /proc")
        finally:
            for job in mgr.all_jobs():
                try:
                    os.killpg(job.pgid, 9)
                except OSError:
                    pass
            mgr.stop()

    def test_samples_before_operation_are_not_used(self):
        """暂停前开始、暂停后才结束的采样，不得把作业确认为 PAUSED。"""
        mgr = self.make_manager(scan_interval=0.05, scan_delay=0.3)
        job = mgr.start_job(30, 1000, 1, 5.0)
        try:
            # 等批次真正的进程出来，并被至少一轮采样看到
            self.assertTrue(self.wait_until(lambda: not job.processes_pending, 5))
            seq_before = job.processes_seq
            accepted_note = mgr.pause(job.id)
            self.assertTrue(accepted_note[1])
            required = job.required_seq
            self.assertGreater(required, seq_before,
                               "暂停后要求的采样序号必须大于旧采样")
            self.assertTrue(job.processes_pending, "暂停受理后清单应标待更新")

            # 下一轮采样一开始就暂停了 0.3s（模拟慢扫描），此间不得确认 PAUSED
            time.sleep(0.05)
            if job.state == jobsmod.STATE_PAUSING:
                self.assertTrue(job.processes_pending)
            paused = self.wait_until(lambda: job.state == jobsmod.STATE_PAUSED, 5)
            self.assertTrue(paused, "有效采样到达后应确认已暂停")
            self.assertGreaterEqual(job.processes_seq, required)
            self.assertFalse(job.processes_pending)
        finally:
            try:
                os.killpg(job.pgid, 9)
            except OSError:
                pass
            mgr.stop()

    def test_terminal_state_ignores_late_samples_and_ops(self):
        mgr = self.make_manager(scan_interval=0.05, scan_delay=0.2)
        job = mgr.start_job(0.2, 1000, 1, 5.0)
        try:
            self.assertTrue(self.wait_until(lambda: job.ended, 5))
            state = job.state
            ended_at = job.ended_at
            # 等到巡检又跑了几轮（迟到采样）
            rounds = mgr.inspector_info()["scan_rounds"]
            self.wait_until(lambda: mgr.inspector_info()["scan_rounds"] >= rounds + 4, 5)
            self.assertEqual(job.state, state)
            self.assertEqual(job.ended_at, ended_at)
            self.assertFalse(job.processes)
            # 迟到的暂停/继续不得改动
            for op in (mgr.pause, mgr.resume):
                got, accepted, _ = op(job.id)
                self.assertFalse(accepted)
                self.assertEqual(got.state, state)
                self.assertEqual(got.ended_at, ended_at)
        finally:
            try:
                os.killpg(job.pgid, 9)
            except OSError:
                pass
            mgr.stop()

    def test_control_not_blocked_by_slow_scan(self):
        """慢扫描期间 pause/resume/snapshot 都在毫秒级返回。"""
        mgr = self.make_manager(scan_interval=0.05, scan_delay=1.0)
        job = mgr.start_job(30, 1000, 1, 5.0)
        try:
            self.wait_until(lambda: not job.processes_pending, 6)
            t0 = time.time()
            _, accepted, _ = mgr.pause(job.id)
            for _ in range(20):
                mgr.job_snapshot(job)
            cost = time.time() - t0
            self.assertTrue(accepted)
            self.assertLess(cost, 0.2, "慢扫描期间控制与快照被阻塞 %.3fs" % cost)
        finally:
            try:
                os.killpg(job.pgid, 9)
            except OSError:
                pass
            mgr.stop()

    def test_resume_requires_sample_after_resume(self):
        mgr = self.make_manager(scan_interval=0.05, scan_delay=0.2)
        job = mgr.start_job(30, 1000, 1, 5.0)
        try:
            self.wait_until(lambda: not job.processes_pending, 5)
            mgr.pause(job.id)
            self.wait_until(lambda: job.state == jobsmod.STATE_PAUSED, 5)
            seq_at_pause = job.processes_seq
            _, accepted, _ = mgr.resume(job.id)
            self.assertTrue(accepted)
            self.assertGreater(job.required_seq, seq_at_pause)
            self.assertTrue(job.processes_pending)
            self.assertTrue(self.wait_until(lambda: not job.processes_pending, 5))
            self.assertGreaterEqual(job.processes_seq, job.required_seq)
        finally:
            try:
                os.killpg(job.pgid, 9)
            except OSError:
                pass
            mgr.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
