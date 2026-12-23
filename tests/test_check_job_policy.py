"""scripts/check-job-policy.py: refuse pod specs that could break NRP's usage policy."""
import importlib.util
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("cjp", ROOT / "scripts" / "check-job-policy.py")
cjp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cjp)


def pod(cpu="2", mem="8Gi", prio=None, measured=None):
    s = {"containers": [{"resources": {"requests": {"cpu": cpu, "memory": mem}}}]}
    if prio:
        s["priorityClassName"] = prio
    meta = {"annotations": {cjp.ANNOTATION: measured}} if measured else {}
    return meta, s


class TestPolicy(unittest.TestCase):
    def test_default_priority_unmeasured_refused(self):
        # The 2026-12-22 hex: 2 CPU, 8 GiB, default priority, no probe.
        self.assertTrue(cjp.check_pod(*pod()))

    def test_opportunistic_passes(self):
        self.assertEqual(cjp.check_pod(*pod(prio="opportunistic")), [])

    def test_small_pod_exempt(self):
        self.assertEqual(cjp.check_pod(*pod(cpu="1", mem="2Gi")), [])

    def test_measured_and_sized_passes(self):
        self.assertEqual(cjp.check_pod(*pod(cpu="2", mem="3Gi", measured="cpu=1.2 mem=1.9Gi")), [])

    def test_measured_but_oversized_refused(self):
        # 1.9 GiB used of 8 GiB is 24%: inside NRP's 20% floor, outside our 40% margin.
        r = cjp.check_pod(*pod(measured="cpu=1.2 mem=1.9Gi"))
        self.assertEqual(len(r), 1)
        self.assertIn("mem", r[0])

    def test_measured_missing_resource_refused(self):
        self.assertTrue(cjp.check_pod(*pod(cpu="2", mem="3Gi", measured="mem=1.9Gi")))

    def test_limit_counts_as_request(self):
        meta, s = {}, {"containers": [{"resources": {"limits": {"cpu": "4", "memory": "16Gi"}}}]}
        self.assertTrue(cjp.check_pod(meta, s))

    def test_configmap_embedded_jobs_checked(self):
        inner = ("apiVersion: batch/v1\nkind: Job\nmetadata: {name: x-hex}\nspec:\n  template:\n"
                 "    spec:\n      containers:\n      - resources: {requests: {cpu: '2', memory: 8Gi}}\n")
        doc = {"kind": "ConfigMap", "metadata": {"name": "x-yamls"}, "data": {"x-hex.yaml": inner}}
        refused = [r for _, m, s in cjp.templates(doc) for r in cjp.check_pod(m, s)]
        self.assertEqual(len(refused), 1)


if __name__ == "__main__":
    unittest.main()
