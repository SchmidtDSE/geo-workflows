"""File size and checksum fields that the Coral Reef Watch cron jobs write (#1058, #1061)."""
import hashlib
import importlib.util
import io
import json
import pathlib
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

SRC = pathlib.Path(__file__).parent.parent / "catalog/coral-reef-watch/k8s/cog-assets.py"
N = "https://s3-west.nrp-nautilus.io/b/"


def fields(data):
    return len(data), "1220" + hashlib.sha256(data).hexdigest()


class CogAssets(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location("cog_assets", SRC)
        self.m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.m)
        self.store = {}
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.m.rclone = self.rclone
        self.m.checksum = self.checksum

    def checksum(self, remote):
        if remote[6:] not in self.store:
            raise OSError(f"cannot read {remote}")
        return fields(self.store[remote[6:]])

    def rclone(self, cmd, *a, check=True):
        a = [x for x in a if x != "--files-only"]
        key = lambda r: r.removeprefix("nrp:b/")
        if cmd == "cat":
            if key(a[0]) not in self.store:
                raise self.m.subprocess.CalledProcessError(3, "cat")
            return self.store[key(a[0])].decode()
        if cmd == "lsf":
            return "\n".join(k[len(key(a[0])):] for k in self.store if k.startswith(key(a[0])))
        if cmd == "copyto":
            src = self.store[key(a[0])] if a[0].startswith("nrp:") else pathlib.Path(a[0]).read_bytes()
            self.store[key(a[1])] = src
            return ""
        raise AssertionError(cmd)

    def seed(self, p, assets, **files):
        self.store[f"t/{p}/collection.json"] = json.dumps(
            {"id": f"x/t/{p}", "title": "Sea surface temperature (5 km)", "assets": assets}).encode()

    def run_main(self, tier, p, dry=False):
        self.m.DRY_RUN = dry
        with mock.patch.object(sys, "argv", ["x", "b", "t", tier, p]), \
                mock.patch.dict("os.environ", {"OUT_DIR": self.tmp.name}), \
                redirect_stdout(io.StringIO()) as out, redirect_stderr(out):
            try:
                self.m.main()
            except SystemExit as e:
                return out.getvalue(), e.code
        return out.getvalue(), 0

    def coll(self, p):
        return json.loads(self.store[f"t/{p}/collection.json"])

    def check(self, coll, p):
        for k, a in coll["assets"].items():
            if "*" in a["href"]:
                self.assertNotIn("file:checksum", a)
            else:
                want = fields(self.store[a["href"][len(N):]])
                self.assertEqual((a["file:size"], a["file:checksum"]), want, k)

    def daily(self):
        self.seed("sst", {"hex": {"href": N + "t/sst/hex/h0=*/data_0.parquet"},
                          "thumbnail": {"href": N + "t/sst/thumbnail.png"}})
        self.store["t/sst/thumbnail.png"] = b"png"
        self.store["t/sst/cog/sst-20261228.tif"] = b"day one"

    def test_rolling_file_gets_new_fields_each_day(self):
        self.daily()
        self.run_main("daily", "sst")
        first = self.coll("sst")
        self.check(first, "sst")
        self.assertIn(self.m.EXT["file"], first["stac_extensions"])
        self.store["t/sst/cog/sst-20261229.tif"] = b"day two"  # same size as the day before
        self.run_main("daily", "sst")
        second = self.coll("sst")
        self.check(second, "sst")
        self.assertNotEqual(first["assets"]["sst-cog"]["file:checksum"], second["assets"]["sst-cog"]["file:checksum"])

    def test_second_run_changes_nothing(self):
        self.daily()
        self.run_main("daily", "sst")
        before = self.store["t/sst/collection.json"]
        self.assertIn("unchanged", self.run_main("daily", "sst")[0])
        self.assertEqual(before, self.store["t/sst/collection.json"])

    def test_dry_run_predicts_the_published_fields(self):
        self.daily()
        stored = set(self.store)
        self.run_main("daily", "sst", dry=True)
        self.assertEqual(stored, set(self.store))
        dry = json.loads(pathlib.Path(self.tmp.name, "sst.json").read_text())
        self.run_main("daily", "sst")
        self.assertEqual(dry["assets"], self.coll("sst")["assets"])

    def test_unreadable_file_leaves_the_collection_and_fails(self):
        self.daily()
        del self.store["t/sst/thumbnail.png"]
        before = self.store["t/sst/collection.json"]
        out, code = self.run_main("daily", "sst")
        self.assertTrue(code)
        self.assertEqual(before, self.store["t/sst/collection.json"])

    def test_files_mode_refreshes_fields_only(self):
        self.seed("blob", {"table": {"href": N + "t/blob/data_0.parquet", "title": "T",
                                     "file:size": 1, "file:checksum": "old"}})
        self.store["t/blob/data_0.parquet"] = b"rows"
        self.assertEqual(self.run_main("files", "blob")[1], 0)
        c = self.coll("blob")
        self.check(c, "blob")
        self.assertEqual(list(c["assets"]), ["table"])
        self.assertNotIn("renders", c)

    def test_annual_years_carry_fields(self):
        self.seed("sst-mean", {})
        for y in (2024, 2025):
            self.store[f"t/sst-mean/cog/sst-mean-{y}.tif"] = str(y).encode()
        self.run_main("annual", "sst-mean")
        c = self.coll("sst-mean")
        self.assertEqual(len(c["assets"]), 2)
        self.check(c, "sst-mean")

    def colours(self, p, tier, files, live=None, **published):
        self.seed(p, {})
        c = self.coll(p)
        c["table:columns"] = [{"name": "bleaching_alert_area", "description": "Level: 0=No Stress, 1=Watch"}]
        c["renders"] = live or {}
        self.store[f"t/{p}/collection.json"] = json.dumps(c).encode()
        for f in files:
            self.store[f"t/{p}/cog/{p}-{f}.tif"] = f.encode()
        self.store.update({f"nrp:public-titiler/colormaps/{k.replace('_', '-')}.json": v for k, v in published.items()})
        self.assertEqual(self.run_main(tier, p)[1], 0)
        return self.coll(p)["renders"]

    MAP = {"0": "#C8FAFA", "1": "#FFF000"}

    def test_live_colormap_name_survives_a_rebuild(self):
        live = {"baa": {"assets": ["baa-cog"], "colormap": self.MAP, "colormap_name": "kept"}}
        self.assertEqual(self.colours("baa", "daily", ["20261229"], live)["baa"]["colormap_name"], "kept")

    def test_new_year_takes_the_series_name(self):
        live = {"data": {"assets": ["data"], "colormap": self.MAP, "colormap_name": "series"}}
        r = self.colours("baa-max", "annual", ["2025", "2026"], live)
        self.assertEqual({r[f"baa-max-cog-{y}"]["colormap_name"] for y in (2025, 2026)}, {"series"})

    def test_lost_name_comes_back_only_if_published_with_these_colours(self):
        good = b'{"0":[200,250,250,255],"1":[255,240,0,255]}'
        self.assertEqual(self.colours("baa", "daily", ["20261229"], x_t_baa__baa=good)["baa"]["colormap_name"],
                         "x-t-baa--baa")
        self.assertNotIn("colormap_name", self.colours("baa", "daily", ["20261229"], x_t_baa__baa=b'{"0":[1,2,3,255]}')["baa"])


if __name__ == "__main__":
    unittest.main()
