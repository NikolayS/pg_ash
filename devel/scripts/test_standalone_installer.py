#!/usr/bin/env python3
"""Unit tests for the standalone plain-SQL installer generator (#323)."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import ash_sql_chain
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

    def test_check_detects_drift_and_crlf(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "ash-install.sql"
            dst = root / "ash-install-standalone.sql"
            src.write_bytes(bsi.DEVEL_SOURCE.read_bytes())
            bsi.verify_pair(src, dst, check_only=False)

            # Mutate content -> must fail loudly.
            original_bytes = dst.read_bytes()
            dst.write_bytes(original_bytes + b"\n-- drift\n")
            with self.assertRaisesRegex(ValueError, "out of date"):
                bsi.verify_pair(src, dst, check_only=True)

            # Mutate line endings to CRLF -> must fail loudly.
            dst.write_bytes(original_bytes.replace(b"\n", b"\r\n"))
            with self.assertRaisesRegex(ValueError, "out of date"):
                bsi.verify_pair(src, dst, check_only=True)

    def test_missing_or_duplicate_wrappers_fail_closed(self) -> None:
        source = bsi.read_exact_utf8(bsi.DEVEL_SOURCE)

        no_header = source.replace(bsi.HEADER_WRAPPER_BLOCK, "begin;\n", 1)
        with self.assertRaisesRegex(ValueError, "expected exactly 1 psql header wrapper block"):
            bsi.generate_standalone_text(no_header)

        dup_header = source.replace(
            bsi.HEADER_WRAPPER_BLOCK,
            bsi.HEADER_WRAPPER_BLOCK + bsi.HEADER_WRAPPER_BLOCK,
            1,
        )
        with self.assertRaisesRegex(ValueError, "expected exactly 1 psql header wrapper block"):
            bsi.generate_standalone_text(dup_header)

        no_footer = source.replace(bsi.FOOTER_WRAPPER_BLOCK, "commit;\n", 1)
        with self.assertRaisesRegex(ValueError, "expected exactly 1 psql footer wrapper block"):
            bsi.generate_standalone_text(no_footer)

        dup_footer = source + bsi.FOOTER_WRAPPER_BLOCK
        with self.assertRaisesRegex(ValueError, "expected exactly 1 psql footer wrapper block"):
            bsi.generate_standalone_text(dup_footer)

        no_fresh_comment = source.replace(bsi.SOURCE_FRESH_INSTALL_LINE, "", 1)
        with self.assertRaisesRegex(ValueError, "expected exactly 1 fresh-install comment line"):
            bsi.generate_standalone_text(no_fresh_comment)

        no_tx_comment = source.replace(bsi.SOURCE_TX_COMMENT_BLOCK, "", 1)
        with self.assertRaisesRegex(ValueError, "expected exactly 1 transaction-behavior header comment block"):
            bsi.generate_standalone_text(no_tx_comment)

        dup_tx_comment = source.replace(
            bsi.SOURCE_TX_COMMENT_BLOCK,
            bsi.SOURCE_TX_COMMENT_BLOCK + bsi.SOURCE_TX_COMMENT_BLOCK,
            1,
        )
        with self.assertRaisesRegex(ValueError, "expected exactly 1 transaction-behavior header comment block"):
            bsi.generate_standalone_text(dup_tx_comment)

    def test_generated_header_replaces_psql_only_claims(self) -> None:
        standalone = bsi.read_exact_utf8(bsi.DEVEL_STANDALONE)
        header = standalone[:2500]
        self.assertNotIn("\\i sql/ash-install.sql", header)
        self.assertNotIn("cached in a psql variable", header)
        self.assertIn("disable_ddl_transaction!", header)
        self.assertIn("SQLSTATE 25001", header)
        self.assertIn("--released", bsi._regen_hint(bsi.RELEASED_STANDALONE))
        self.assertNotIn("--released", bsi._regen_hint(bsi.DEVEL_STANDALONE))

    def test_stray_psql_metacommands_and_variables_rejected(self) -> None:
        source = bsi.read_exact_utf8(bsi.DEVEL_SOURCE)
        cases = (
            ("\\echo oops\n", "unexpected backslash / psql meta-command"),
            ("select :my_psql_var;\n", "unexpected psql variable reference"),
            ("select :'quoted_var';\n", "unexpected psql variable reference"),
            ('select :"quoted_ident";\n', "unexpected psql variable reference"),
            ("select :{?defined_var};\n", "unexpected psql variable reference"),
            ("select (array[1,2,3])[1:'2'], :bad_var; -- don't\n", "unexpected psql variable reference"),
            ("select E'\\\\'; \\set x 1\n", "unexpected backslash / psql meta-command"),
        )
        for snippet, expected_err in cases:
            with self.subTest(snippet=snippet.strip()):
                injected = source.replace("do $$\nbegin\n", snippet + "do $$\nbegin\n", 1)
                with self.assertRaisesRegex(ValueError, expected_err):
                    bsi.generate_standalone_text(injected)

    def test_sql_literals_comments_casts_and_dollar_identifiers_allowed(self) -> None:
        sql = (
            "/* outer /* nested \\set and :var */ still comment :x */\n"
            "-- line comment \\gset :var :'v' :\"i\"\n"
            "begin;\n"
            "select E'\\x1b[38;2;80;250;123m', 'literal \\\\ :not_a_var', 1::int, 1::\"text\";\n"
            "select (array[1,2,3])[1:'2'];\n"
            "select foo$bar$baz from t;\n"
            "do $fn$\n"
            "declare v int := 1;\n"
            "begin\n"
            "  perform E'\\n', regexp_replace('a', '\\s+', '');\n"
            "end $fn$;\n"
            "commit;\n"
        )
        bsi.assert_no_psql_metacommands(sql)

    def test_unterminated_tokens_fail_closed(self) -> None:
        for bad_sql, expected_err in (
            ("/* outer /* inner */", "unterminated /\\* block comment"),
            ("select 'unterminated", "unterminated '...' string literal"),
            ("select E'unterminated\\'", "unterminated E'...' string literal"),
            ('select "unterminated', 'unterminated "\\.\\.\\." identifier'),
            ("select $tag$unterminated", "unterminated dollar-quoted literal"),
        ):
            with self.subTest(bad_sql=bad_sql):
                with self.assertRaisesRegex(ValueError, expected_err):
                    bsi.assert_no_psql_metacommands(bad_sql)

    def test_requires_standalone_threshold(self) -> None:
        for ver, expected in (
            ("1.5", False),
            ("2.0-alpha1", False),
            ("2.0-beta1", False),
            ("2.0-rc1", False),
            ("2.0-rc3", False),
            ("2.0-rc4", True),
            ("2.0", True),
            ("2.1-alpha1", True),
            ("2.1", True),
        ):
            with self.subTest(version=ver):
                self.assertEqual(bsi.requires_standalone(ver), expected)

    def test_release_stamp_requires_and_verifies_standalone_on_v2_0_plus(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "ash-install.sql"
            standalone = root / "ash-install-standalone.sql"
            old_ver = ash_sql_chain.install_version(bsi.DEVEL_SOURCE)
            stamped = bsi.read_exact_utf8(bsi.DEVEL_SOURCE).replace(old_ver, "2.0")
            src.write_bytes(stamped.encode("utf-8"))

            # Missing standalone on v2.0 must fail closed.
            with self.assertRaisesRegex(ValueError, "standalone installer missing"):
                check_release_stamp.check_release_stamp("v2.0", src)

            # Present and in sync -> PASS.
            bsi.verify_pair(src, standalone, check_only=False)
            msg = check_release_stamp.check_release_stamp("v2.0", src)
            self.assertIn("ash-install-standalone.sql", msg)

            # Mutated standalone -> rejected.
            standalone.write_bytes(
                (bsi.read_exact_utf8(standalone) + "\n-- stale\n").encode("utf-8")
            )
            with self.assertRaisesRegex(ValueError, "out of date"):
                check_release_stamp.check_release_stamp("v2.0", src)

            # Historical payload filename (ash-1.5.sql) must not check sibling standalone.
            hist = root / "ash-1.5.sql"
            hist.write_bytes(
                bsi.read_exact_utf8(bsi.DEVEL_SOURCE).replace(old_ver, "1.5").encode("utf-8")
            )
            hist_msg = check_release_stamp.check_release_stamp("v1.5", hist)
            self.assertNotIn("ash-install-standalone.sql", hist_msg)


if __name__ == "__main__":
    unittest.main()
