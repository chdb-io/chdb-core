#!/usr/bin/env python3

import os
import sys
import unittest
from chdb.session import Session


# The full build links ICU (lowerUTF8 and the other Unicode case functions), the NLP functions
# and libstemmer (stem, system.stemmers) on Linux and macOS. chdb-core-lite and the Windows
# build leave them out, so there the functions raise Code 46 and the table Code 60.
_MISSING = os.environ.get("CHDB_LITE") == "1" or sys.platform == "win32"


class TestUnicodeCaseAndStem(unittest.TestCase):
    def setUp(self):
        self.session = Session()

    def tearDown(self):
        self.session.close()

    def _value(self, sql):
        return self.session.query(sql, "TSVRaw").bytes().decode().rstrip("\n")

    def _expect_lite_missing(self, sql, code="Code: 46"):
        with self.assertRaises(Exception) as ctx:
            self.session.query(sql, "TSVRaw")
        self.assertIn(code, str(ctx.exception))

    def test_unicode_case_conversion(self):
        cases = [
            ("SELECT lowerUTF8('ÄBC')", "äbc"),
            ("SELECT upperUTF8('äbc')", "ÄBC"),
            ("SELECT lowerUTF8('ΣΟΦΙΑ')", "σοφια"),
            # ICU's full case mapping: one character becomes two.
            ("SELECT upperUTF8('straße')", "STRASSE"),
            ("SELECT caseFoldUTF8('Straße')", "strasse"),
        ]
        for sql, expected in cases:
            with self.subTest(sql=sql):
                if _MISSING:
                    self._expect_lite_missing(sql)
                else:
                    self.assertEqual(self._value(sql), expected)

    def test_unicode_normalization(self):
        # NFC and NFD come with ICU's code. NFKC, NFKD and NFKC_Casefold read ICU data files,
        # which the trimmed ICU data on macOS keeps (contrib/icudata-minimal).
        cases = [
            (r"SELECT hex(normalizeUTF8NFC('e\xCC\x81'))", "C3A9"),
            ("SELECT hex(normalizeUTF8NFD('é'))", "65CC81"),
            ("SELECT removeDiacriticsUTF8('Crème Brûlée')", "Creme Brulee"),
            ("SELECT normalizeUTF8NFKC('ﬁ①')", "fi1"),
            ("SELECT hex(normalizeUTF8NFKD('ﬁé'))", "666965CC81"),
            ("SELECT normalizeUTF8NFKCCasefold('ＡＢＣ Straße')", "abc strasse"),
        ]
        for sql, expected in cases:
            with self.subTest(sql=sql):
                if _MISSING:
                    self._expect_lite_missing(sql)
                else:
                    self.assertEqual(self._value(sql), expected)

    def test_stem(self):
        cases = [
            ("SELECT stem('running', 'english')", "run"),
            ("SELECT stem('blessing', 'en')", "bless"),
            ("SELECT stem(['running', 'jumps', 'easily'], 'english')", "['run','jump','easili']"),
            ("SELECT stem('katzen', 'german')", "katz"),
        ]
        for sql, expected in cases:
            with self.subTest(sql=sql):
                if _MISSING:
                    self._expect_lite_missing(sql)
                else:
                    self.assertEqual(self._value(sql), expected)

    def test_stem_unknown_language(self):
        if _MISSING:
            self._expect_lite_missing("SELECT stem('english', 'running')")
            return
        # The word comes first: the language is the second argument.
        with self.assertRaises(Exception) as ctx:
            self.session.query("SELECT stem('english', 'running')", "TSVRaw")
        self.assertIn("Language 'running' is not supported", str(ctx.exception))

    def test_system_stemmers(self):
        sql = "SELECT count() > 10, countIf(name = 'english') FROM system.stemmers"
        if _MISSING:
            self._expect_lite_missing(sql, "Code: 60")
            return
        self.assertEqual(self._value(sql), "1\t1")

    def test_detect_language(self):
        # Another of the NLP functions, and one that needs no dictionary files.
        sql = (
            "SELECT detectLanguage('Je pense que je ne parviendrai jamais à parler français comme un natif.') "
            "SETTINGS allow_experimental_nlp_functions = 1"
        )
        if _MISSING:
            self._expect_lite_missing(sql)
            return
        self.assertEqual(self._value(sql), "fr")

    def test_materialized_columns(self):
        # The shape of the materialized columns Loom's schema creates.
        if _MISSING:
            self._expect_lite_missing("SELECT lowerUTF8('x'), stem('x', 'en')")
            return
        self.session.query("CREATE DATABASE IF NOT EXISTS nlp_test")
        self.session.query("DROP TABLE IF EXISTS nlp_test.docs")
        self.session.query(
            """
            CREATE TABLE nlp_test.docs
            (
                content String,
                content_lc String MATERIALIZED lowerUTF8(content),
                content_stem String MATERIALIZED
                    arrayStringConcat(arrayMap(t -> stem(t, 'en'), splitByNonAlpha(lower(content))), ' ')
            )
            ENGINE = MergeTree ORDER BY tuple()
            """
        )
        self.session.query("INSERT INTO nlp_test.docs (content) VALUES ('Running DOGS jumped'), ('ÜBER Straße')")
        self.assertEqual(
            self._value("SELECT content_lc, content_stem FROM nlp_test.docs WHERE content LIKE 'Running%'"),
            "running dogs jumped\trun dog jump",
        )
        self.assertEqual(
            self._value("SELECT content_lc FROM nlp_test.docs WHERE content LIKE 'ÜBER%'"),
            "über straße",
        )


if __name__ == "__main__":
    unittest.main()
