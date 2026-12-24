from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import unittest

from speedtest.directory.registry import Registry, ServerRecord


class RegistryConcurrencyTests(unittest.TestCase):
    def test_duplicate_id_rejected_when_replace_disabled(self) -> None:
        reg = Registry(allow_replace=False)
        rec1 = ServerRecord("srv-1", "10.0.0.1", 7001, 7002)
        rec2 = ServerRecord("srv-1", "10.0.0.2", 7101, 7102)

        ok1, status1 = reg.register(rec1)
        ok2, status2 = reg.register(rec2)

        self.assertTrue(ok1)
        self.assertEqual(status1, "REGISTERED")
        self.assertFalse(ok2)
        self.assertEqual(status2, "DUPLICATE_ID")
        self.assertEqual(reg.list_servers(), [rec1])

    def test_duplicate_id_replaced_when_replace_enabled(self) -> None:
        reg = Registry(allow_replace=True)
        rec1 = ServerRecord("srv-1", "10.0.0.1", 7001, 7002)
        rec2 = ServerRecord("srv-1", "10.0.0.2", 7101, 7102)

        self.assertTrue(reg.register(rec1)[0])
        ok2, status2 = reg.register(rec2)
        self.assertTrue(ok2)
        self.assertEqual(status2, "REGISTERED")
        self.assertEqual(reg.list_servers(), [rec2])

    def test_concurrent_register_discover_deregister_no_races(self) -> None:
        reg = Registry(allow_replace=False)
        worker_count = 16
        per_worker = 25
        registered_ids: list[str] = []

        def _worker(tid: int) -> int:
            successes = 0
            for i in range(per_worker):
                sid = f"srv-{tid}-{i}"
                rec = ServerRecord(sid, "192.168.1.10", 7000 + i, 8000 + i)
                ok, _ = reg.register(rec)
                if ok:
                    successes += 1
                snapshot = reg.list_servers()
                self.assertTrue(all(isinstance(item, ServerRecord) for item in snapshot))
                if i % 3 == 0:
                    reg.deregister(sid)
            return successes

        with ThreadPoolExecutor(max_workers=worker_count) as pool:
            futures = [pool.submit(_worker, tid) for tid in range(worker_count)]
            results = [f.result() for f in futures]

        self.assertEqual(sum(results), worker_count * per_worker)

        # Clean up remaining entries and verify empty registry behavior.
        for item in reg.list_servers():
            reg.deregister(item.server_id)
            registered_ids.append(item.server_id)

        self.assertEqual(reg.list_servers(), [])
        self.assertFalse(reg.deregister("non-existent"))


if __name__ == "__main__":
    unittest.main()
