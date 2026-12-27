from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from logger_core import (
    LogStore, adif_fields_to_qso, parse_adif, qso_hash, qso_to_adif_fields, qso_to_adif_record,
)
from online_services import upload_fields
from wsjtx_sync import qso_to_wsjtx_adif_record


def record(mode: str, submode: str = "", local_id: str = "id-1") -> str:
    sub = f"<SUBMODE:{len(submode)}>{submode}" if submode else ""
    return (f"<APP_AFUTOOLS_ID:{len(local_id)}>{local_id}<CALL:6>DL1ABC<QSO_DATE:8>20261220<TIME_ON:6>120700"
            f"<BAND:3>20m<FREQ:6>14.074<MODE:{len(mode)}>{mode}{sub}<EOR>\n")


def read(text: str) -> dict:
    return adif_fields_to_qso(parse_adif("x<EOH>\n" + text)[0])


class AdifModeTests(unittest.TestCase):
    def pair(self, qso: dict) -> tuple:
        fields = qso_to_adif_fields(qso)
        return fields["MODE"], fields["SUBMODE"]

    def test_modes_follow_the_adif_enumeration(self):
        for mode, expected in {
            "FT8": ("FT8", None), "FT4": ("MFSK", "FT4"), "JS8": ("MFSK", "JS8"), "JTTY": ("MFSK", "JTTY"), "FT2": ("MFSK", "FT2"),
            "Q65": ("MFSK", "Q65"), "USB": ("SSB", "USB"), "PSK31": ("PSK", "PSK31"), "CW": ("CW", None),
        }.items():
            with self.subTest(mode=mode):
                self.assertEqual(self.pair({"mode": mode}), expected)

    def test_old_ft8_spelling_is_read_and_corrected(self):
        old, new = read(record("MFSK", "FT8")), read(record("FT8"))
        self.assertEqual(old["mode"], "FT8")
        self.assertEqual(self.pair(old), ("FT8", None))
        # The sync must not see an edited QSO because of the new spelling.
        self.assertEqual(qso_hash(old), qso_hash(new))
        self.assertEqual(qso_to_adif_record(old), qso_to_adif_record(new))

    def test_ft8_never_keeps_a_foreign_main_mode(self):
        for main in ("DATA", "DIGI", "DIGITAL", "PKT", "MFSK"):
            with self.subTest(main=main):
                qso = read(record(main, "FT8"))
                self.assertEqual(self.pair(qso), ("FT8", None))
                fields = upload_fields(qso, "qrz", "DA6IT")
                self.assertEqual((fields["MODE"], fields.get("SUBMODE")), ("FT8", None))

    def test_other_original_pairs_are_kept(self):
        for mode, submode in (("MFSK", "FT4"), ("MFSK", "JTTY"), ("MFSK", "Q65"), ("PSK", "PSK63"), ("SSB", "LSB")):
            with self.subTest(submode=submode):
                self.assertEqual(self.pair(read(record(mode, submode))), (mode, submode))

    def test_bare_jtty_from_older_files_is_corrected(self):
        self.assertEqual(self.pair(read(record("JTTY"))), ("MFSK", "JTTY"))

    def test_uploads_and_wsjtx_file_use_the_same_spelling(self):
        old = read(record("MFSK", "FT8"))
        fields = upload_fields(old, "qrz", "DA6IT")
        self.assertEqual((fields["MODE"], fields.get("SUBMODE")), ("FT8", None))
        self.assertIn("<MODE:3>FT8", qso_to_wsjtx_adif_record(old))
        self.assertNotIn("SUBMODE", qso_to_wsjtx_adif_record(old))

    def test_mixed_log_file_is_converted_on_rewrite(self):
        with tempfile.TemporaryDirectory() as folder:
            store = LogStore(Path(folder))
            first = store.add(read(record("FT8", local_id="a")))
            path = store.canonical_path
            with path.open("a", encoding="utf-8", newline="") as handle:
                handle.write(record("MFSK", "FT8", local_id="b").replace("DL1ABC", "DL2XYZ"))
            store = LogStore(Path(folder))
            self.assertEqual([q["mode"] for q in store.scan()], ["FT8", "FT8"])
            store.update(first["local_id"], {**first, "comment": "x"})
            text = path.read_text(encoding="utf-8")
            self.assertEqual(text.count("<MODE:3>FT8"), 2)
            self.assertNotIn("MFSK", text)


if __name__ == "__main__":
    unittest.main()
