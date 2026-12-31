#!/usr/bin/env python3
"""Unit tests for duration-weighted LPT test sharding (shard_tests.py & go-test-shard.sh)."""
from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import random
import stat
import subprocess
import sys
import tempfile
import unittest

SCRIPTS_DIR = Path(__file__).resolve().parent
SHARD_SCRIPT = SCRIPTS_DIR / "shard_tests.py"
SHELL_SCRIPT = SCRIPTS_DIR / "go-test-shard.sh"
WEIGHTS_FILE = SCRIPTS_DIR / "nfs-test-weights.json"


def load_sharder():
    spec = importlib.util.spec_from_file_location("shard_tests", SHARD_SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


st = load_sharder()


class GoTestShardTest(unittest.TestCase):
    def test_nfs_weights_file_is_valid_positive_map(self):
        weights = st.load_weights(WEIGHTS_FILE)
        self.assertGreaterEqual(len(weights), 40)
        self.assertEqual(weights["TestRandomOrdersShowNoHalfFile"], 100.0)
        self.assertEqual(weights["TestLateRenameLinkDoubtPreservedMtime"], 80.0)
        for name, w in weights.items():
            self.assertTrue(name.startswith("Test"), f"unexpected key: {name}")
            self.assertGreater(w, 0.0)

    def test_partition_completeness_and_disjointness(self):
        weights = st.load_weights(WEIGHTS_FILE)
        tests = sorted(weights.keys()) + [f"TestFastUnit{i:04d}" for i in range(250)]
        for parts in (1, 2, 3, 4, 8):
            with self.subTest(parts=parts):
                bins, totals = st.partition_lpt(tests, parts=parts, weights=weights)
                self.assertEqual(len(bins), parts)
                flat = [name for b in bins for name in b]
                self.assertEqual(len(flat), len(set(flat)), "duplicate test across shards")
                self.assertEqual(set(flat), set(tests), "dropped or extra test across shards")
                self.assertAlmostEqual(sum(totals), sum(weights.get(t, 1.0) for t in tests), places=6)

    def test_partition_determinism_independent_of_input_order(self):
        weights = {"TestHeavyA": 50.0, "TestHeavyB": 50.0, "TestMed": 20.0}
        tests = ["TestHeavyA", "TestHeavyB", "TestMed", "TestZ", "TestA", "TestM", "TestB"]
        baseline_bins, baseline_totals = st.partition_lpt(tests, parts=3, weights=weights)
        rng = random.Random(42)
        for _ in range(10):
            shuffled = list(tests)
            rng.shuffle(shuffled)
            bins, totals = st.partition_lpt(shuffled, parts=3, weights=weights)
            self.assertEqual((bins, totals), (baseline_bins, baseline_totals))

    def test_tie_breaking_weight_desc_name_asc_and_bin_index_asc(self):
        bins, totals = st.partition_lpt(
            ["TestC", "TestA", "TestB", "TestD"],
            parts=3,
            weights={"TestA": 10.0, "TestB": 10.0, "TestC": 10.0, "TestD": 5.0},
        )
        self.assertEqual(bins, [["TestA", "TestD"], ["TestB"], ["TestC"]])
        self.assertEqual(totals, [15.0, 10.0, 10.0])

    def test_balanced_weight_distribution_with_nfs_weights(self):
        weights = st.load_weights(WEIGHTS_FILE)
        tests = sorted(weights.keys()) + [f"TestUnit{i:03d}" for i in range(600)]
        for parts in (3, 8):
            with self.subTest(parts=parts):
                bins, totals = st.partition_lpt(tests, parts=parts, weights=weights)
                self.assertTrue(all(len(b) > 0 for b in bins))
                self.assertLessEqual(max(totals) - min(totals), 2.0, f"unbalanced: {totals}")

    def test_fallback_when_weights_file_absent(self):
        self.assertEqual(st.load_weights(Path("/nonexistent/does-not-exist-weights.json")), {})
        self.assertEqual(st.load_weights(None), {})
        tests = [f"TestItem{i:02d}" for i in range(11)]
        bins, totals = st.partition_lpt(tests, parts=3, weights={})
        self.assertEqual(sorted(len(b) for b in bins), [3, 4, 4])
        self.assertEqual(sorted(totals), [3.0, 4.0, 4.0])
        self.assertEqual({t for b in bins for t in b}, set(tests))

    def test_cli_stats_file_and_invalid_part(self):
        with tempfile.TemporaryDirectory() as tmp:
            stats_path = Path(tmp) / "stats.txt"
            proc = subprocess.run(
                [sys.executable, str(SHARD_SCRIPT), "--part", "1", "--parts", "2",
                 "--weights", str(WEIGHTS_FILE), "--stats-file", str(stats_path)],
                input="TestRandomOrdersShowNoHalfFile\nTestFast1\nTestFast2\n",
                text=True, capture_output=True, check=True,
            )
            self.assertEqual(proc.stdout.strip().splitlines(), ["TestRandomOrdersShowNoHalfFile"])
            stats = stats_path.read_text(encoding="utf-8")
            self.assertIn("est weight 100.0s of 102.0s", stats)
            self.assertIn("weighted=1", stats)

            bad = subprocess.run(
                [sys.executable, str(SHARD_SCRIPT), "--part", "3", "--parts", "2"],
                input="TestA\n", text=True, capture_output=True, check=False,
            )
            self.assertEqual(bad.returncode, 2)

    def test_go_test_shard_shell_end_to_end_with_fake_go(self):
        expected = [
            "TestRandomOrdersShowNoHalfFile",
            "TestLateRenameLinkDoubtPreservedMtime",
            "TestAlpha", "TestBeta", "TestGamma", "TestDelta",
        ]
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            bin_dir = tmp_dir / "bin"
            bin_dir.mkdir()
            ran_log = tmp_dir / "ran.log"
            fake_go = bin_dir / "go"
            fake_go.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, re, sys\n"
                f"tests = {expected!r}\n"
                "args = sys.argv[1:]\n"
                "if '-list' in args:\n"
                "    print('\\n'.join(tests + ['ok example/pkg 0.001s']))\n"
                "    sys.exit(0)\n"
                "rx = re.compile(args[args.index('-run') + 1])\n"
                "matched = [t for t in tests if rx.search(t)]\n"
                "with open(os.environ['FAKE_RAN_LOG'], 'a', encoding='utf-8') as fh:\n"
                "    fh.writelines(t + '\\n' for t in matched)\n"
                "for t in matched:\n"
                "    print(json.dumps({'Action': 'pass', 'Test': t, 'Elapsed': 0.1}))\n",
                encoding="utf-8",
            )
            fake_go.chmod(fake_go.stat().st_mode | stat.S_IXUSR)
            env = {**os.environ, "PATH": f"{bin_dir}:{os.environ.get('PATH', '')}", "FAKE_RAN_LOG": str(ran_log)}

            for part in (1, 2):
                proc = subprocess.run(
                    ["bash", str(SHELL_SCRIPT), "./nfs", f"{part}/2", "-timeout=5m"],
                    env=env, capture_output=True, text=True, check=True,
                )
                self.assertIn("est weight", proc.stdout)
            all_ran = ran_log.read_text(encoding="utf-8").splitlines()
            self.assertEqual((len(all_ran), set(all_ran)), (len(expected), set(expected)))

            ran_log.unlink()
            for part in (1, 2):
                proc = subprocess.run(
                    ["bash", str(SHELL_SCRIPT), "./cache", f"{part}/2"],
                    env=env, capture_output=True, text=True, check=True,
                )
                self.assertIn("weighted=0", proc.stdout)
            fallback_ran = ran_log.read_text(encoding="utf-8").splitlines()
            self.assertEqual((len(fallback_ran), set(fallback_ran)), (len(expected), set(expected)))


if __name__ == "__main__":
    unittest.main()
