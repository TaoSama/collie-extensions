from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
from threading import Event
import unittest
from unittest.mock import patch

from update_market import INDEX_NAME, update_market


class UpdateMarketTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.candidate = self.root / "candidate.json"
        self.index = self.root / INDEX_NAME
        self.prior = json.dumps({"extensions": [
            {"id": "first", "version": "1.0.0"},
            {"id": "second", "version": "1.0.0"},
        ]})
        self.index.write_text(self.prior, encoding="utf-8")
        entries = []
        for ext_id in ("first", "second"):
            manifest = {"id": ext_id, "version": "1.0.1"}
            directory = self.root / "extensions" / ext_id
            directory.mkdir(parents=True)
            (directory / "collie-extension.json").write_text(json.dumps(manifest), encoding="utf-8")
            entries.append(dict(manifest, package={
                "url": f"release:{ext_id}-v1.0.1/{ext_id}-1.0.1.tar.gz",
                "sha256": "a" * 64,
                "size": 123,
            }))
        self.proposed = json.dumps({"extensions": entries})
        self.candidate.write_text(self.proposed, encoding="utf-8")

    def asset(self, ext_id):
        return {
            "name": f"{ext_id}-1.0.1.tar.gz",
            "state": "uploaded",
            "size": 123,
            "digest": "sha256:" + "a" * 64,
        }

    def release(self, ext_id):
        return json.dumps({"isDraft": False, "assets": [self.asset(ext_id)]})

    @patch("update_market.subprocess.check_output")
    def test_publishes_index_after_verifying_every_release(self, release_view):
        release_view.side_effect = [self.release("first"), self.release("second")]
        update_market(self.root, self.candidate, "owner/market", ["first", "second"])
        self.assertEqual(json.loads(self.index.read_text(encoding="utf-8")), json.loads(self.proposed))
        self.assertEqual([call.args[0][3] for call in release_view.call_args_list],
                         ["first-v1.0.1", "second-v1.0.1"])

    @patch("update_market.subprocess.check_output")
    def test_leaves_index_in_place_when_second_asset_is_unverified(self, release_view):
        second = self.asset("second")
        cases = [
            {"isDraft": True, "assets": [second]},
            {"isDraft": False, "assets": []},
            {"isDraft": False, "assets": [dict(second, state="new")]},
            {"isDraft": False, "assets": [dict(second, size=122)]},
            {"isDraft": False, "assets": [dict(second, digest="sha256:" + "b" * 64)]},
        ]
        for release in cases:
            with self.subTest(release=release):
                release_view.side_effect = [self.release("first"), json.dumps(release)]
                with self.assertRaisesRegex(ValueError, "second-v1.0.1"):
                    update_market(self.root, self.candidate, "owner/market", ["first", "second"])
                self.assertEqual(self.index.read_text(encoding="utf-8"), self.prior)

    @patch("update_market.subprocess.check_output")
    def test_rejects_an_index_built_before_the_current_manifest(self, release_view):
        manifest = self.root / "extensions" / "second" / "collie-extension.json"
        manifest.write_text('{"id":"second","version":"1.0.2"}', encoding="utf-8")
        release_view.return_value = self.release("first")
        with self.assertRaisesRegex(ValueError, "current manifest for second"):
            update_market(self.root, self.candidate, "owner/market", ["first", "second"])
        self.assertEqual(self.index.read_text(encoding="utf-8"), self.prior)

    def test_rejects_stale_selected_entry_even_when_it_matches_the_index(self):
        self.candidate.write_text(self.prior, encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "current manifest for first"):
            update_market(self.root, self.candidate, "owner/market", ["first"])
        self.assertEqual(self.index.read_text(encoding="utf-8"), self.prior)

    @patch("update_market.subprocess.check_output")
    def test_stale_candidate_preserves_other_published_entries(self, release_view):
        current = json.loads(self.prior)
        recent = {"id": "recent", "version": "2.0.0"}
        current["extensions"][1]["version"] = "1.0.2"
        current["extensions"].append(recent)
        self.index.write_text(json.dumps(current), encoding="utf-8")
        release_view.return_value = self.release("first")
        update_market(self.root, self.candidate, "owner/market", ["first"])
        self.assertEqual(json.loads(self.index.read_text(encoding="utf-8"))["extensions"], [
            json.loads(self.proposed)["extensions"][0],
            recent,
            current["extensions"][1],
        ])
        release_view.assert_called_once()

    def test_rejects_a_missing_selected_extension(self):
        with self.assertRaisesRegex(ValueError, "missing absent"):
            update_market(self.root, self.candidate, "owner/market", ["absent"])
        self.assertEqual(self.index.read_text(encoding="utf-8"), self.prior)

    @patch("update_market.subprocess.check_output")
    def test_concurrent_publications_preserve_both_extensions(self, release_view):
        verifying_first, verified_second = Event(), Event()

        def release(args, **kwargs):
            ext_id = args[3].split("-v")[0]
            if ext_id == "first":
                verifying_first.set()
                if not verified_second.wait(5):
                    raise TimeoutError("second publication did not finish")
            return self.release(ext_id)

        release_view.side_effect = release
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(update_market, self.root, self.candidate, "owner/market", ["first"])
            try:
                self.assertTrue(verifying_first.wait(5))
                second = pool.submit(update_market, self.root, self.candidate, "owner/market", ["second"])
                second.result(timeout=5)
            finally:
                verified_second.set()
            first.result(timeout=5)
        self.assertEqual(json.loads(self.index.read_text(encoding="utf-8")), json.loads(self.proposed))

    @patch("update_market.verify_release")
    def test_rejects_changes_while_verifying_release(self, verify):
        for changed in ("entry", "manifest"):
            with self.subTest(changed=changed):
                manifest = self.root / "extensions/first/collie-extension.json"
                manifest.write_text('{"id":"first","version":"1.0.1"}', encoding="utf-8")
                self.index.write_text(self.prior, encoding="utf-8")
                updated = json.loads(self.prior)
                updated["extensions"][0]["name"] = "Changed"
                persisted = json.dumps(updated)
                if changed == "entry":
                    verify.side_effect = lambda *_: self.index.write_text(persisted, encoding="utf-8")
                else:
                    verify.side_effect = lambda *_: manifest.write_text(
                        '{"id":"first","version":"1.0.2"}', encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "changed during publication"):
                    update_market(self.root, self.candidate, "owner/market", ["first"])
                self.assertEqual(self.index.read_text(encoding="utf-8"),
                                 persisted if changed == "entry" else self.prior)

    @patch("update_market.subprocess.check_output")
    def test_same_version_preserves_installation_source(self, release_view):
        original = json.loads(self.proposed)
        entry = original["extensions"][0]
        self.index.write_text(self.proposed, encoding="utf-8")
        candidate = json.loads(self.proposed)
        package = entry["package"]
        for source in (
            {"package": dict(package, sha256="b" * 64)},
            {"package": dict(package, url="release:other/first.tar.gz")},
            {"package": dict(package, size=124)},
            {"path": "extensions/first"},
        ):
            with self.subTest(source=source):
                candidate["extensions"][0] = {"id": "first", "version": entry["version"], **source}
                self.candidate.write_text(json.dumps(candidate), encoding="utf-8")
                if "package" in source:
                    new_package = source["package"]
                    asset = dict(self.asset("first"), name=new_package["url"].rsplit("/", 1)[1],
                                 size=new_package["size"], digest="sha256:" + new_package["sha256"])
                    release_view.return_value = json.dumps({"isDraft": False, "assets": [asset]})
                with self.assertRaisesRegex(ValueError, "bump the version"):
                    update_market(self.root, self.candidate, "owner/market", ["first"])
                self.assertEqual(json.loads(self.index.read_text(encoding="utf-8")), original)
        release_view.assert_not_called()
        candidate["extensions"][0] = dict(entry, description="Updated description")
        self.candidate.write_text(json.dumps(candidate), encoding="utf-8")
        release_view.return_value = self.release("first")
        update_market(self.root, self.candidate, "owner/market", ["first"])
        self.assertEqual(json.loads(self.index.read_text(encoding="utf-8")), candidate)
