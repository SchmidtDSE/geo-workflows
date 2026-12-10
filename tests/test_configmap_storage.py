"""scripts/check-configmap-storage.py and scripts/job-configmap.py (NRP: objects are not storage)."""
import argparse
import importlib.util
import pathlib
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / file)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


chk = load("check_configmap_storage", "check-configmap-storage.py")
jc = load("job_configmap", "job-configmap.py")


class TestCheck(unittest.TestCase):
    def f(self, name, text):
        return chk.findings(pathlib.Path(name), text)

    def test_create_configmap_flagged(self):
        self.assertEqual(len(self.f("x/job.yaml", "#   kubectl create configmap s -n ns --from-file=a.py\n")), 1)

    def test_apply_configmap_yaml_flagged(self):
        self.assertEqual(len(self.f("x/README.md", "kubectl apply -f x/configmap.yaml -f x/workflow.yaml")), 1)

    def test_helper_and_generated_banner_pass(self):
        self.assertEqual(self.f("x/run.sh", "scripts/job-configmap.py x/workflow.yaml --configmap x/configmap.yaml"), [])
        self.assertEqual(self.f("x/configmap.yaml", "#   kubectl create configmap x-yamls \\"), [])


class TestJobConfigmap(unittest.TestCase):
    def test_from_file_and_size_limit(self):
        with tempfile.TemporaryDirectory() as d:
            small = pathlib.Path(d, "a.py"); small.write_text("print(1)\n")
            args = argparse.Namespace(configmap=None, name="j-script", from_file=[str(small)])
            cm = jc.build_configmap(args, "geo-workflows")
            self.assertEqual(cm["data"], {"a.py": "print(1)\n"})
            self.assertEqual(cm["metadata"]["namespace"], "geo-workflows")
            big = pathlib.Path(d, "b.json"); big.write_text("x" * (jc.MAX_BYTES + 1))
            args.from_file = [f"k={big}"]
            with self.assertRaises(SystemExit):
                jc.build_configmap(args, "geo-workflows")

    def test_mounted(self):
        job = {"spec": {"template": {"spec": {"volumes": [{"name": "y", "configMap": {"name": "n-yamls"}}]}}}}
        self.assertEqual(jc.mounted(job), {"n-yamls"})


if __name__ == "__main__":
    unittest.main()
