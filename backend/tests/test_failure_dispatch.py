"""失败历史深度查询、重试交接与名额并发的契约测试。"""
from __future__ import annotations

import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app import failure_dispatch as fd
from app.dispatch_feature import Delivery, Lease, Receipt, acknowledge, claim, enqueue


class FailureDispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )

    def register(self, target, batch, reason="接口超时", failed_at=None,
                 attempt=None, reference=None):
        return fd.register_failure(
            fd.FailureIn(
                target=target, batch=batch, reason=reason,
                failed_at=failed_at, attempt=attempt, reference=reference,
            )
        )

    # ------------------------------------------------------------------
    # 深度翻页：突破“最近一百条”，且不跳过最早一页
    # ------------------------------------------------------------------
    def test_cursor_pagination_reaches_beyond_recent_hundred(self):
        ids = [
            self.register("P6", f"B{i:02d}", failed_at=1_000_000 + i)["id"]
            for i in range(125)
        ]
        seen: list[int] = []
        cursor = None
        first_page = None
        while True:
            page = fd.list_failures(target="P6", limit=20, cursor=cursor)
            if first_page is None:
                first_page = page
            seen.extend(item["id"] for item in page["items"])
            self.assertEqual(page["total"], 125)
            cursor = page["next_cursor"]
            if cursor is None:
                break
        self.assertEqual(sorted(seen), ids)
        self.assertEqual(len(seen), len(set(seen)))
        # 第一页必须是最早的失败，升序排列
        self.assertEqual(first_page["items"][0]["id"], ids[0])
        self.assertEqual(first_page["items"][-1]["id"], ids[19])
        # 深页之后仍可用记录 id 直接定位原记录
        deep = fd.get_failure(ids[124])
        self.assertEqual(deep["批次编号"], "B124")

    def test_new_failures_during_paging_do_not_shift_old_window(self):
        old_ids = [
            self.register("P6", f"O{i:02d}", failed_at=1_000 + i)["id"]
            for i in range(25)
        ]
        # 固定查询窗口：后续写入的新失败落在窗口之外，不得扰动窗口内的旧记录翻页
        first = fd.list_failures(target="P6", failed_before=4_000, limit=10)
        self.assertEqual(first["total"], 25)
        cursor = first["next_cursor"]
        new_ids = [
            self.register("P6", f"N{i:02d}", failed_at=5_000 + i)["id"]
            for i in range(10)
        ]
        rest_seen: list[int] = []
        while cursor is not None:
            page = fd.list_failures(
                target="P6", failed_before=4_000, limit=10, cursor=cursor
            )
            rest_seen.extend(item["id"] for item in page["items"])
            cursor = page["next_cursor"]
        visited = [item["id"] for item in first["items"]] + rest_seen
        self.assertEqual(visited, old_ids)  # 最早一页不跳过，旧记录不重复
        self.assertTrue(set(new_ids).isdisjoint(visited))
        # 窗口放开后，新失败可在其所属时刻段被翻到
        latest = fd.list_failures(target="P6", limit=100)
        self.assertEqual(latest["total"], 35)
        self.assertIn(new_ids[-1], [item["id"] for item in latest["items"]])

    # ------------------------------------------------------------------
    # 目标 / 批次 / 尝试 / 时刻 筛选，同编号不得串目标
    # ------------------------------------------------------------------
    def test_filters_distinguish_target_batch_and_attempt(self):
        b09_p6 = self.register("P6", "B09", failed_at=100)
        b09_p6_second = self.register("P6", "B09", failed_at=130)
        b09_p7 = self.register("P7", "B09", failed_at=150)
        b14_p6 = self.register("P6", "B14", failed_at=160)
        self.assertEqual(b09_p6["尝试序号"], 1)
        self.assertEqual(b09_p6_second["尝试序号"], 2)

        p6 = fd.list_failures(target="P6", limit=50)
        p6_ids = {item["id"] for item in p6["items"]}
        self.assertIn(b09_p6["id"], p6_ids)
        self.assertIn(b14_p6["id"], p6_ids)
        self.assertNotIn(b09_p7["id"], p6_ids)  # P7 的失败不得翻进 P6 的待办

        p6_b09 = fd.list_failures(target="P6", batch="B09", limit=50)
        self.assertEqual(
            sorted(item["id"] for item in p6_b09["items"]),
            sorted([b09_p6["id"], b09_p6_second["id"]]),
        )
        p7_b09 = fd.list_failures(target="P7", batch="B09", limit=50)
        self.assertEqual([item["id"] for item in p7_b09["items"]], [b09_p7["id"]])

        windowed = fd.list_failures(
            target="P6", failed_after=120, failed_before=180,
            unhandled_only=False, limit=50,
        )
        self.assertEqual(
            sorted(item["id"] for item in windowed["items"]),
            sorted([b09_p6_second["id"], b14_p6["id"]]),
        )

    def test_duplicate_attempt_registration_is_conflict(self):
        self.register("P6", "B09", attempt=3, failed_at=100)
        with self.assertRaises(HTTPException) as error:
            self.register("P6", "B09", attempt=3, failed_at=101)
        self.assertEqual(error.exception.status_code, 409)
        # 不同目标的相同批次相同尝试序号互不冲突
        other = self.register("P7", "B09", attempt=3, failed_at=102)
        self.assertEqual(other["尝试序号"], 3)

    # ------------------------------------------------------------------
    # 重试转交：稳定待办号、成功原投递拒绝补发
    # ------------------------------------------------------------------
    def test_handoff_is_idempotent_and_blocks_succeeded_delivery(self):
        original = enqueue(Delivery(reference="JOB-B09", message="P6/B09 首发"))
        lease = claim(Lease(worker="w1"))
        acknowledge(original["id"], Receipt(token=lease["token"]))  # 原投递已成功

        # 已成功的原投递不得再登记失败，更不能触发新补发
        with self.assertRaises(HTTPException) as error:
            success_ref = self.register("P6", "B09", reference="JOB-B09", failed_at=100)
        self.assertEqual(error.exception.status_code, 409)

        failed = self.register("P6", "B14", reference=None, failed_at=200)
        ticket = fd.handoff_to_retry(failed["id"], fd.RetryIn())
        again = fd.handoff_to_retry(failed["id"], fd.RetryIn())
        self.assertEqual(again["id"], ticket["id"])
        self.assertEqual(again["待办号"], ticket["待办号"])
        self.assertTrue(fd.get_failure(failed["id"])["已转交"])
        # 已转交的失败不再出现在默认的“未处理”视图
        unhandled = fd.list_failures(target="P6", limit=50)
        self.assertNotIn(failed["id"], [item["id"] for item in unhandled["items"]])
        handled = fd.list_failures(target="P6", unhandled_only=False, limit=50)
        self.assertIn(failed["id"], [item["id"] for item in handled["items"]])

    def test_handoff_unknown_failure_is_404(self):
        with self.assertRaises(HTTPException) as error:
            fd.handoff_to_retry(999, fd.RetryIn())
        self.assertEqual(error.exception.status_code, 404)

    def test_register_failure_against_unknown_or_succeeded_reference(self):
        with self.assertRaises(HTTPException) as error:
            self.register("P6", "B09", reference="GHOST", failed_at=100)
        self.assertEqual(error.exception.status_code, 404)
        # 已成功的投递不允许再登记失败
        enqueue(Delivery(reference="DONE-1", message="成功件"))
        done_lease = claim(Lease(worker="w"))
        acknowledge(done_lease["id"], Receipt(token=done_lease["token"]))
        with self.assertRaises(HTTPException) as conflict:
            self.register("P6", "B10", reference="DONE-1", failed_at=100)
        self.assertEqual(conflict.exception.status_code, 409)

    # ------------------------------------------------------------------
    # 名额并发：最后一个名额的归属明确，其他人排队
    # ------------------------------------------------------------------
    def test_last_slot_contention_grants_one_and_queues_others(self):
        fd.configure_quota("P6", fd.QuotaIn(quota_limit=1))
        b09 = self.register("P6", "B09", failed_at=100)
        b14 = self.register("P6", "B14", failed_at=200)
        results: list[dict] = []
        errors: list[Exception] = []
        barrier = threading.Barrier(2)

        def submit(failure_id):
            try:
                barrier.wait()
                results.append(fd.handoff_to_retry(failure_id, fd.RetryIn()))
            except Exception as exc:  # pragma: no cover - 测试期不应发生
                errors.append(exc)

        t1 = threading.Thread(target=submit, args=(b09["id"],))
        t2 = threading.Thread(target=submit, args=(b14["id"],))
        t1.start(); t2.start(); t1.join(); t2.join()
        self.assertEqual(errors, [])
        states = {item["批次编号"]: item["状态"] for item in results}
        self.assertEqual(sorted(states.values()), ["占额", "排队"])
        status = fd.quota_status("P6")
        self.assertEqual(status["名额上限"], 1)
        self.assertEqual(status["剩余名额"], 0)
        self.assertEqual(status["占额数"] + status["排队数"], 2)
        # 接班人按待办号即可判断 B09 是否占到名额
        tickets = fd.list_retry_tickets(target="P6", limit=10)
        b09_view = next(item for item in tickets["items"] if item["批次编号"] == "B09")
        self.assertIn(b09_view["状态"], ("占额", "排队"))

    def test_quota_is_scoped_per_target_and_window(self):
        fd.configure_quota("P6", fd.QuotaIn(quota_limit=1))
        p6_fail = self.register("P6", "B20", failed_at=100)
        p7_fail = self.register("P7", "B20", failed_at=101)
        p6_ticket = fd.handoff_to_retry(p6_fail["id"], fd.RetryIn())
        p7_ticket = fd.handoff_to_retry(p7_fail["id"], fd.RetryIn())
        self.assertEqual(p6_ticket["状态"], "占额")
        self.assertEqual(p7_ticket["状态"], "排队")  # P7 未配置名额，默认排队
        fd.configure_quota("P7", fd.QuotaIn(quota_limit=5))
        p7_more = self.register("P7", "B21", failed_at=102)
        self.assertEqual(fd.handoff_to_retry(p7_more["id"], fd.RetryIn())["状态"], "占额")
        # 另一窗口的名额独立
        fd.configure_quota("P6", fd.QuotaIn(quota_limit=3, slot_window="明晚"))
        other_window = self.register("P6", "B22", failed_at=103)
        ticket = fd.handoff_to_retry(other_window["id"], fd.RetryIn(slot_window="明晚"))
        self.assertEqual(ticket["状态"], "占额")
        self.assertEqual(fd.quota_status("P6", "明晚")["剩余名额"], 2)

    # ------------------------------------------------------------------
    # 交接单受理与独立办结
    # ------------------------------------------------------------------
    def test_accept_and_complete_ticket_lifecycle(self):
        fd.configure_quota("P6", fd.QuotaIn(quota_limit=2))
        f1 = self.register("P6", "B09", failed_at=100)
        f2 = self.register("P6", "B14", failed_at=101)
        ticket = fd.handoff_to_retry(f1["id"], fd.RetryIn())
        fd.handoff_to_retry(f2["id"], fd.RetryIn())

        accepted = fd.accept_retry_ticket(ticket["id"], fd.AcceptIn(worker="夜班甲"))
        self.assertEqual(accepted["状态"], "办理中")
        self.assertTrue(accepted["token"])
        # 同一接班人重复受理拿到同一凭证
        again = fd.accept_retry_ticket(ticket["id"], fd.AcceptIn(worker="夜班甲"))
        self.assertEqual(again["token"], accepted["token"])
        # 他人不得抢单
        with self.assertRaises(HTTPException) as error:
            fd.accept_retry_ticket(ticket["id"], fd.AcceptIn(worker="夜班乙"))
        self.assertEqual(error.exception.status_code, 409)
        # 凭证不符不能办结
        with self.assertRaises(HTTPException) as error:
            fd.complete_retry_ticket(ticket["id"], fd.CompleteIn(token="wrong"))
        self.assertEqual(error.exception.status_code, 409)
        completed = fd.complete_retry_ticket(
            ticket["id"], fd.CompleteIn(token=accepted["token"])
        )
        self.assertEqual(completed["状态"], "已办结")
        with self.assertRaises(HTTPException) as error:
            fd.complete_retry_ticket(ticket["id"], fd.CompleteIn(token=accepted["token"]))
        self.assertEqual(error.exception.status_code, 409)
        # 已开始的另一笔补发仍可独立办结，P6 名额与其他目标不受影响
        other = fd.list_retry_tickets(target="P6", batch="B14", limit=10)
        other_id = other["items"][0]["id"]
        other_accept = fd.accept_retry_ticket(other_id, fd.AcceptIn(worker="夜班乙"))
        other_done = fd.complete_retry_ticket(
            other_id, fd.CompleteIn(token=other_accept["token"])
        )
        self.assertEqual(other_done["状态"], "已办结")
        self.assertEqual(fd.quota_status("P6")["已办结数"], 2)

    def test_accept_unknown_ticket_is_404(self):
        with self.assertRaises(HTTPException) as error:
            fd.accept_retry_ticket(4242, fd.AcceptIn(worker="x"))
        self.assertEqual(error.exception.status_code, 404)

    def test_invalid_cursor_and_time_are_rejected(self):
        with self.assertRaises(HTTPException) as error:
            fd.list_failures(cursor="not-base64-json")
        self.assertEqual(error.exception.status_code, 422)
        with self.assertRaises(HTTPException) as error:
            self.register("P6", "B09", failed_at="not-a-time")
        self.assertEqual(error.exception.status_code, 422)

    def test_invalid_quota_rejected(self):
        with self.assertRaises(Exception):
            fd.QuotaIn(quota_limit=-1)


if __name__ == "__main__":
    unittest.main()
