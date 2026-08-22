import tempfile
import unittest
import zipfile
from pathlib import Path
import importlib.util


MODULE_PATH = Path(__file__).with_name("build_merged_baseline_dpk.py")
SPEC = importlib.util.spec_from_file_location("build_merged_baseline_dpk", MODULE_PATH)
assert SPEC and SPEC.loader
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class MergedBaselineDpkTests(unittest.TestCase):
    def test_only_tickdomain_manifest_is_removed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.dpk"
            output = root / "merged.dpk"
            with zipfile.ZipFile(source, "w") as archive:
                archive.writestr("config/model/hardware.bin", b"hardware")
                archive.writestr(
                    "config/model/tickdomain_model_manifest.json", b"domain"
                )
                archive.writestr("script/main.py", b"main")
            self.assertEqual(MODULE.build(source, output), 1)
            with zipfile.ZipFile(output) as archive:
                self.assertEqual(
                    archive.namelist(), ["config/model/hardware.bin", "script/main.py"]
                )
                self.assertEqual(archive.read("config/model/hardware.bin"), b"hardware")

    def test_fanout_config_is_renamed_for_recipe_alias(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.dpk"
            output = root / "merged.dpk"
            with zipfile.ZipFile(source, "w") as archive:
                archive.writestr(
                    "config/tickdomain-fanout-twin/hardware.bin", b"hardware"
                )
                archive.writestr(
                    "config/tickdomain-fanout-twin/tickdomain_model_manifest.json",
                    b"domain",
                )
            MODULE.build(source, output)
            with zipfile.ZipFile(output) as archive:
                self.assertIn("config/merged-baseline/hardware.bin", archive.namelist())
                self.assertNotIn(
                    "config/tickdomain-fanout-twin/hardware.bin", archive.namelist()
                )


if __name__ == "__main__":
    unittest.main()
