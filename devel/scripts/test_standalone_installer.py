#!/usr/bin/env python3
"""Unit tests for the standalone plain-SQL installer generator (#323)."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import build_standalone_installer as bsi
import check_release_stamp


class StandaloneInstallerUnitTest(unittest.TestCase):
    def test_committed_devel_standalone_matches_source(self) -> None:
        result = subprocess.run(
            [sys.executable, str(Path(bsi.__file__)), "--check"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("standalone installer OK:", result.stdout)

    def test_check_detects_drift(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "ash-install.sql"
            dst = root / "ash-install-standalone.sql"
            src.write_text(bsi.DEVEL_SOURCE.read_text(encoding="utf-8"), encoding="utf-8")
            bsi.verify_pair(src, dst, check_only=False)
            # Mutate target and confirm --check fails loudly.
            dst.write_text(dst.read_text(encoding="utf-8") + "\n-- drift\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "out of date"):
                bsi.verify_pair(src, dst, check_only=True)

    def test_missing_header_wrapper_fails_closed(self) -> None:
        source = bsi.DEVEL_SOURCE.read_text(encoding="utf-8").replace(
            bsi.HEADER_WRAPPER_BLOCK, "begin;\n", 1
        )
        with self.assertRaisesRegex(ValueError, "expected exactly 1 psql header wrapper block"):
            bsi.generate_standalone_text(source)

    def test_missing_footer_wrapper_fails_closed(self) -> None:
        source = bsi.DEVEL_SOURCE.read_text(encoding="utf-8").replace(
            bsi.FOOTER_WRAPPER_BLOCK, "commit;\n", 1
        )
        with self.assertRaisesRegex(ValueError, "expected exactly 1 psql footer wrapper block"):
            bsi.generate_standalone_text(source)

    def test_stray_psql_metacommand_rejected(self) -> None:
        source = bsi.DEVEL_SOURCE.read_text(encoding="utf-8")
        injected = source.replace("do $$\nbegin\n", "\\echo oops\ndo $$\nbegin\n", 1)
        with self.assertRaisesRegex(ValueError, "unexpected backslash / psql meta-command"):
            bsi.generate_standalone_text(injected)

    def test_stray_psql_variable_rejected(self) -> None:
        source = bsi.DEVEL_SOURCE.read_text(encoding="utf-8")
        injected = source.replace("do $$\nbegin\n", "select :my_psql_var;\ndo $$\nbegin\n", 1)
        with self.assertRaisesRegex(ValueError, "unexpected psql variable reference"):
            bsi.generate_standalone_text(injected)

    def test_backslashes_inside_strings_and_dollar_quotes_allowed(self) -> None:
        sql = (
            "/* comment with \\set and :var */\n"
            "-- line comment \\gset :var\n"
            "begin;\n"
            "select E'\\x1b[38;2;80;250;123m', 'literal \\\\ :not_a_var', 1::int;\n"
            "do $fn$\n"
            "declare v int := 1;\n"
            "begin\n"
            "  perform E'\\n', regexp_replace('a', '\\s+', '');\n"
            "end $fn$;\n"
            "commit;\n"
        )
        bsi.assert_no_psql_metacommands(sql)

    def test_release_stamp_checks_standalone_when_present(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "ash-install.sql"
            standalone = root / "ash-install-standalone.sql"
            source_text = bsi.DEVEL_SOURCE.read_text(encoding="utf-8")
            # Re-stamp copy to 2.0 for testing
            old_ver = "2.0-rc3"
            if old_ver not in source_text:
                import ash_sql_chain
                old_ver = ash_sql_chain.install_version(bsi.DEVEL_SOURCE)
            stamped = source_text.replace(old_ver, "2.0")
            src.write_text(stamped, encoding="utf-8")
            bsi.verify_pair(src, standalone, check_only=False)

            msg = check_release_stamp.check_release_stamp("v2.0", src)
            self.assertIn("standalone", msg)

            # Mutate standalone and confirm release stamp rejects it.
            standalone.write_text(
                standalone.read_text(encoding="utf-8") + "\n-- stale\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "out of date"):
                check_release_stamp.check_release_stamp("v2.0", src)


if __name__ == "__main__":
    unittest.main()
