"""check-generated-manifests.py recognises the tool under both of its names (SchmidtDSE/hexbuild#433)."""
import contextlib
import importlib.util
import io
import os
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT = pathlib.Path(__file__).resolve().parent.parent / "scripts" / "check-generated-manifests.py"
spec = importlib.util.spec_from_file_location("check_generated_manifests", SCRIPT)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def run(text):
    """Exit code of the check on a catalog holding one manifest."""
    cwd = os.getcwd()
    with tempfile.TemporaryDirectory() as t:
        recipe = pathlib.Path(t, "catalog", "x", "k8s")
        recipe.mkdir(parents=True)
        (recipe / "hex.yaml").write_text(text)
        os.chdir(t)
        try:
            with mock.patch.object(sys, "argv", ["check"]), contextlib.redirect_stdout(io.StringIO()):
                return mod.main()
        finally:
            os.chdir(cwd)


class BothNames(unittest.TestCase):
    def test_undeclared_call_is_refused(self):
        for tool in ("cng-datasets", "hexbuild"):
            self.assertEqual(run(f"command: {tool} raster --input a.tif\n"), 1, tool)

    def test_banner_or_reason_passes(self):
        for tool in ("cng-datasets", "hexbuild"):
            call = f"command: {tool} raster --input a.tif\n"
            self.assertEqual(run(f"# Generation command: {tool} raster-workflow\n" + call), 0, tool)
            self.assertEqual(run("# HAND-ROLLED: a reason (#1)\n" + call), 0, tool)

    def test_image_name_is_not_a_call(self):
        self.assertEqual(run("image: ghcr.io/schmidtdse/hexbuild:latest\n"), 0)


if __name__ == "__main__":
    unittest.main()
