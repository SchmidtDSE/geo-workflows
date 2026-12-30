#!/usr/bin/env python3
"""Tests for scripts/series_items.py (#1026). No network; the mirror test needs stac-geoparquet.

Run: python3 -m unittest discover -s tests -v
"""
import copy
import importlib.util
import json
import pathlib
import tempfile
import unittest
import unittest.mock

_SCRIPTS = pathlib.Path(__file__).resolve().parent.parent / "scripts"


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, _SCRIPTS / file)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


si = load("series_items", "series_items.py")
guard = load("stac_publish_guard_items", "stac-publish-guard.py")
vs = load("verify_stac_items", "verify-stac.py")
BASE = "https://s3-west.nrp-nautilus.io/public-x/d"


def coll(years=(1990, 2000), **over):
    cog = lambda y: {"href": f"{BASE}-{y}-cog.tif", "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                     "roles": ["data"], "title": f"D, {y} (Cloud-Optimized GeoTIFF)", "description": "x",
                     "raster:bands": [{"nodata": "nan"}]}
    d = {"type": "Collection", "stac_version": "1.1.0", "id": "x/d", "title": "D", "stac_extensions": [],
         "extent": {"spatial": {"bbox": [[-10.0, -5.0, 10.0, 5.0]]}, "temporal": {"interval": [[None, None]]}},
         "links": [{"rel": "self", "href": f"{BASE}/collection.json"},
                   {"rel": "root", "href": "https://s3-west.nrp-nautilus.io/public-data/stac/catalog.json"}],
         "renders": {f"d-{y}": {"title": f"D, {y}", "assets": [f"d-{y}-cog"], "rescale": [[0, 1]]} for y in years},
         "assets": {**{f"d-{y}-cog": cog(y) for y in years},
                    "d-hex": {"href": f"{BASE}/hex/h0=*/data_0.parquet", "roles": ["data"]},
                    "thumbnail": {"href": f"{BASE}/thumbnail.png", "roles": ["thumbnail"],
                                  "description": f"Preview drawn from the collection's render d-{years[-1]}."}}}
    d.update(over)
    return d


class Convert(unittest.TestCase):
    def test_cogs_move_to_dated_items(self):
        before = coll((2000, 1990))
        new, items = si.convert(before)
        self.assertEqual([i["id"] for i in items], ["d-1990", "d-2000"])  # oldest first
        self.assertEqual(items[0]["properties"]["start_datetime"], "1990-01-01T00:00:00Z")
        self.assertEqual(items[0]["assets"]["data"], before["assets"]["d-1990-cog"])
        self.assertEqual(set(new["assets"]), {"d-hex", "thumbnail"})
        self.assertEqual(new["renders"], {"data": {"title": "D", "assets": ["data"], "rescale": [[0, 1]]}})
        self.assertEqual([l["href"] for l in new["links"] if l["rel"] == "item"],
                         ["./d-1990/d-1990.json", "./d-2000/d-2000.json"])
        self.assertEqual(new["assets"]["thumbnail"]["description"], "Preview of D, 1990.")

    def test_keep_assets_adds_items_only(self):
        before = coll()
        new, _ = si.convert(before, keep=True)
        self.assertEqual(new["assets"], before["assets"])
        self.assertEqual(set(new["renders"]), {"data", "d-1990", "d-2000"})

    def test_items_declare_the_file_extension_themselves(self):
        before = coll()
        before["assets"]["d-2000-cog"]["file:checksum"] = "1220ab"
        _, items = si.convert(before)
        self.assertEqual([any(e.startswith(si.FILE_EXT) for e in i["stac_extensions"]) for i in items],
                         [False, True])

    def test_item_titles_drop_the_file_format(self):
        for title, want in {
                "D, 1990 (Cloud-Optimized GeoTIFF)": "D, 1990", "D, 1990 (COG)": "D, 1990",
                "Mangrove extent 1985 (cloud-optimized GeoTIFF, ~30 m)": "Mangrove extent 1985 (~30 m)",
                "Burn severity 1984 (Alaska, 30 m COG)": "Burn severity 1984 (Alaska, 30 m)"}.items():
            self.assertEqual(si.plain_title(title), want)

    def test_keep_assets_rebuild_takes_the_new_look(self):
        new, _ = si.convert(coll(), keep=True)
        new["renders"]["data"]["rescale"] = [[5, 6]]  # an earlier look
        again, _ = si.convert(new, keep=True)
        self.assertEqual(again["renders"]["data"]["rescale"], [[0, 1]])

    def test_a_mask_is_not_part_of_the_series(self):
        before = coll()
        before["assets"]["d-mask-cog"] = {**before["assets"]["d-1990-cog"], "href": f"{BASE}-mask-cog.tif"}
        before["renders"]["d-mask"] = {"title": "Mask", "assets": ["d-mask-cog"], "colormap": {"1": "#000"}}
        for keep in (True, False):
            new, items = si.convert(before, keep=keep, not_series="mask")
            self.assertEqual([i["id"] for i in items], ["d-1990", "d-2000"])
            self.assertIn("d-mask-cog", new["assets"])
            self.assertEqual(new["renders"]["d-mask"], before["renders"]["d-mask"])
        with self.assertRaises(SystemExit):
            si.convert(before)

    def test_dates(self):
        self.assertEqual(si.dates("seagrass-2019-2020-cog", {})["end_datetime"], "2020-12-31T23:59:59Z")
        stated = {"start_datetime": "2004-01-01T00:00:00Z", "end_datetime": "2004-01-31T23:59:59Z"}
        self.assertEqual(si.dates("2004-01", stated)["end_datetime"], stated["end_datetime"])
        for undated in ("greenup-median-cog", "d-1984-1986-of-2020-cog"):
            with self.assertRaises(SystemExit):
                si.dates(undated, {})

    def test_item_id_drops_the_cog_token(self):
        self.assertEqual(si.item_id("mtbs-severity-ak-cog-1984"), "mtbs-severity-ak-1984")
        self.assertEqual(si.item_id("aa-1990-cog"), "aa-1990")

    def test_summary_is_its_own_asset(self):
        d = coll()
        d["assets"]["d-median-cog"] = {**d["assets"]["d-1990-cog"], "href": f"{BASE}-median-1990-2000-cog.tif",
                                       "title": "D, median"}
        d["renders"]["d-median"] = {"title": "D, median", "assets": ["d-median-cog"], "rescale": [[0, 9]]}
        new, items = si.convert(d, summary="median")
        self.assertEqual([i["id"] for i in items], ["d-median", "d-1990", "d-2000"])
        self.assertEqual([list(i["assets"]) for i in items], [["median"], ["data"], ["data"]])
        self.assertEqual(items[0]["properties"]["end_datetime"], "2000-12-31T23:59:59Z")
        self.assertEqual(new["renders"]["median"], {"title": "D, median", "assets": ["median"], "rescale": [[0, 9]]})
        self.assertEqual(new["renders"]["data"]["rescale"], [[0, 1]])
        self.assertEqual(set(new["item_assets"]), {"data", "median"})
        got = vs.with_newest_item(new, load=lambda u: next(i for i in items if u.endswith(f"/{i['id']}.json")))
        self.assertTrue(got["assets"]["data"]["href"].endswith("2000-cog.tif"))
        self.assertIn("median", got["assets"])

    def test_named_copies_of_one_class_colormap_agree(self):
        d = coll()
        for k, r in d["renders"].items():
            r.pop("rescale")
            r.update(colormap={"1": "#fff"}, colormap_name=f"x--{k}")
        self.assertEqual(si.convert(d)[0]["renders"]["data"]["colormap_name"], "x--d-2000")
        d["renders"]["d-1990"]["colormap"] = {"1": "#000"}
        with self.assertRaises(SystemExit):
            si.convert(d)

    def test_differing_renders_are_refused(self):
        d = coll()
        d["renders"]["d-2000"]["rescale"] = [[0, 9]]
        with self.assertRaises(SystemExit):
            si.convert(d)

    def test_a_new_year_rebuilds_a_converted_collection(self):
        """What the CRW annual CronJob does: every year's COG asset is put back on the live
        collection beside its items, and converted again."""
        live, _ = si.convert(coll())
        live["renders"]["data"]["colormap_name"] = "named-since"
        grown = coll((1990, 2000, 2010))
        live["assets"].update({k: a for k, a in grown["assets"].items() if k.endswith("-cog")})
        live["renders"].update(grown["renders"])
        new, items = si.convert(live)
        self.assertEqual([i["id"] for i in items], ["d-1990", "d-2000", "d-2010"])
        self.assertEqual(sum(l["rel"] == "item" for l in new["links"]), 3)
        self.assertEqual(set(new["assets"]), {"d-hex", "thumbnail"})
        self.assertEqual(set(new["renders"]), {"data"})
        self.assertEqual(new["renders"]["data"]["colormap_name"], "named-since")

    def test_readme_section_is_replaced(self):
        first = si.with_section("# D\n\n## Files\n\nx\n\n## License\n\ny\n", "## Rasters by date\n\n2 dates\n\n")
        self.assertEqual(si.with_section(first, "## Rasters by date\n\n3 dates\n\n"), first.replace("2 dates", "3 dates"))
        self.assertLess(first.index("## Rasters"), first.index("## License"))

    def test_nothing_to_convert_is_refused(self):
        once, _ = si.convert(coll())
        with self.assertRaises(SystemExit):
            si.convert(once)

    def test_mirror_reproduces_the_items(self):
        try:
            import stac_geoparquet  # noqa: F401
        except ImportError:
            self.skipTest("stac-geoparquet not installed")
        _, items = si.convert(coll())
        with tempfile.TemporaryDirectory() as t:
            si.write_mirror(items, pathlib.Path(t) / "items.parquet")  # raises on a difference


class GuardAndVerifier(unittest.TestCase):
    def setUp(self):
        self.new, _ = si.convert(coll())

    def test_guard_does_not_restore_renders_of_moved_cogs(self):
        new = copy.deepcopy(self.new)
        _, refused = guard.guard(new, coll(), set())
        self.assertEqual(refused, [])
        self.assertEqual(set(new["renders"]), {"data"})

    def test_guard_refuses_to_undo_items(self):
        _, refused = guard.guard(coll(), self.new, set())
        self.assertEqual(len(refused), 1)
        self.assertTrue(refused[0].startswith("items:"))
        self.assertEqual(guard.guard(coll(), self.new, {"items"})[1], [])

    def codes(self, doc, **kw):
        return {f.code for f in vs.check_series_items(doc, **kw)}

    def test_verifier(self):
        self.assertEqual(self.codes(coll()), set())
        self.assertEqual(self.codes(self.new), {"item-mirror-missing"})
        self.new["assets"]["items"] = {"roles": ["collection-mirror"]}
        self.assertEqual(self.codes(self.new), set())
        self.assertEqual(self.codes(self.new, item_problem=lambda *a: "is gone"), {"item-unpublished"})
        doc = {**self.new, "table:columns": [{"name": "v", "type": "double", "description": "V"}]}
        doc["assets"]["items"].update(type=si.PARQUET, **{"table:columns": [
            {"name": "id", "type": "string", "description": "Item id."}]})
        self.assertNotIn("column-not-in-dictionary", {f.code for f in vs.check_table_columns_placement(doc)})
        self.new["renders"]["old"] = {"assets": ["d-1990-cog"]}
        self.assertEqual(self.codes(self.new), {"render-asset-missing"})

    def test_range_check_measures_the_newest_item(self):
        _, items = si.convert(coll())
        asked = []
        doc = vs.with_newest_item(self.new, load=lambda u: asked.append(u) or items[-1])
        self.assertEqual(asked, [f"{BASE}/d-2000/d-2000.json"])
        doc["renders"]["data"]["colormap_name"] = "viridis"
        seen = []
        vs.check_render_range(doc, stats=lambda href, nd: seen.append(href) or
                              {"percentile_2": 0, "percentile_98": 1})
        self.assertEqual(seen, [f"{BASE}-2000-cog.tif"])

    def test_class_legend_on_the_items_still_defines_codes(self):
        doc = coll()
        for y in (1990, 2000):
            doc["assets"][f"d-{y}-cog"]["raster:bands"] = [{"nodata": 255, "classification:classes": [
                {"value": 1, "name": "mangrove", "title": "Mangrove", "description": "M.", "color_hint": "1B7837"}]}]
        doc["assets"]["d-hex"].update(type=si.PARQUET, **{"table:columns": [
            {"name": "v", "type": "int32", "description": "Class code. Always 1 (mangrove).", "values": [1]}]})
        new, items = si.convert(doc)
        with tempfile.TemporaryDirectory() as d:
            root = pathlib.Path(d)
            (root / "collection.json").write_text(json.dumps(new))
            found = lambda: {f.code for f in vs.verify(str(root / "collection.json"), False, False)[1]}
            with unittest.mock.patch.object(vs, "_get_json", side_effect=OSError):
                self.assertIn("categorical", found())
                for i in items:
                    (root / i["id"]).mkdir()
                    (root / i["id"] / f"{i['id']}.json").write_text(json.dumps(i))
                self.assertNotIn("categorical", found())

    def test_column_checks_skip_the_item_list(self):
        self.new["assets"]["items"] = {"roles": ["collection-mirror"]}
        self.assertEqual(set(vs.without_item_list(self.new)["assets"]), {"d-hex", "thumbnail"})


if __name__ == "__main__":
    unittest.main()
