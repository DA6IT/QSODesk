from __future__ import annotations

import random
import tempfile
import time
import unittest
from pathlib import Path

from external_logging import decode_udp_datagram
from feature_nexus_data import nexus_import_file
from logger_core import (
    LogStore, adif_field, adif_field_utf8, adif_header, parse_adif, parse_foreign_adif, qso_to_adif_record,
)
from test_performance_paths import reference_parse_adif
from wsjtx_sync import read_wsjtx_qsos

VALUES = (
    "Jörg", "Jörg Müller", "Köln", "Öß", "ä", "André ", "Łódź 73", "Владимир Иванов", "東京都 港区", "日本", "Grüße aus Köln 😀",
    "DL1ABC", "", "a <b> c", "Müller <x> Köln", "São Paulo", "é" * 40, "Señor  López",
)


def record(values: list[str], field, separator: str = "") -> str:
    parts = [field("CALL", "DL1ABC")]
    for index, value in enumerate(values):
        parts.append(field(f"X_{index}", value))
    parts.append(field("QTH", "END"))
    return separator.join(part for part in parts if part) + separator + "<EOR>\n"


def expected(values: list[str]) -> dict[str, str]:
    fields = {"CALL": "DL1ABC", "QTH": "END"}
    fields.update({f"X_{i}": v for i, v in enumerate(values) if v})
    return fields


def reference_parse_adif_fast(text: str) -> list[dict[str, str]]:
    """The parser of version 1.0.1, record by record (it copies the rest of the file each time)."""
    header, _, body = text.partition("<EOH>")
    out: list[dict[str, str]] = []
    for part in body.split("<EOR>\n")[:-1]:
        out.extend(reference_parse_adif("<EOH>" + part + "<EOR>"))
    return out


OWN_PIECES = ("ä", "ß", "é", "Ж", "😀", "a", "7", " ", "\n", "<", ">", ":", "<3", "<QTH:2>", "<A:1>", "<CALL:6>DL1ABC", "<EOH>",
              "<<<", "<NOTES:99>", "Grüße", "QSL direkt")


def own_rows(seed: int, count: int) -> list[dict[str, str]]:
    rnd = random.Random(seed)
    text = lambda: "".join(rnd.choice(OWN_PIECES) for _ in range(rnd.randint(0, 9)))  # noqa: E731
    return [
        {"local_id": f"id{i}", "call": "DL1ABC", "qso_date": "2026-10-01", "time_on": f"{i // 3600:02d}{i // 60 % 60:02d}"
         f"{i % 60:02d}", "band": "20m", "mode": "CW", "comment": text(), "notes": text(), "name": text(), "qth": text()}
        for i in range(count)
    ]


TEXT_KEYS = ("comment", "notes", "name", "qth")


class OwnFileTests(unittest.TestCase):
    """The own logbook counts characters; nothing in a comment may change how it is read."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

    def check(self, store: LogStore, rows: list[dict[str, str]]) -> None:
        found = {q["local_id"]: q for q in store.scan()}
        self.assertEqual(len(found), len(rows))
        wrong = [r["local_id"] for r in rows if any(found[r["local_id"]][k] != r[k] for k in TEXT_KEYS)]
        self.assertEqual(wrong, [])

    def test_parser_equals_the_old_one(self):
        rows = own_rows(1, 20_000)
        text = adif_header() + "".join(map(qso_to_adif_record, rows))
        self.assertEqual(parse_adif(text), reference_parse_adif_fast(text))

    def test_heart_in_a_comment_keeps_the_notes(self):
        store = LogStore(self.folder)
        for index in range(2):  # new file, then append through the journal
            store.add({"local_id": f"id{index}", "call": "DL1ABC", "qso_date": "2026-10-01", "time_on": f"12000{index}",
                       "band": "20m", "mode": "CW", "comment": "Schöne Grüße <3", "notes": "QSL direkt"})
        for opened in (store, LogStore(self.folder)):
            for qso in opened.scan():
                self.assertEqual((qso["comment"], qso["notes"]), ("Schöne Grüße <3", "QSL direkt"))

    def test_store_keeps_every_text(self):
        rows = own_rows(2, 3000)
        store = LogStore(self.folder)
        store.add_many(rows[:1500])
        store.add_many(rows[1500:])
        self.check(store, rows)
        store = LogStore(self.folder)
        self.check(store, rows)
        store.update("id5", {**store.find("id5"), "comment": rows[5]["comment"]})
        self.check(LogStore(self.folder), rows)

    def test_exported_file_is_imported_exactly(self):
        rows = own_rows(3, 1500)
        store = LogStore(self.folder / "a")
        store.add_many(rows)
        target = self.folder / "export.adi"
        store.export_adif(target)
        without_header = self.folder / "without-header.adi"
        body = target.read_text(encoding="utf-8").split("<EOH>\n", 1)[1]
        without_header.write_text("<EOH>\n" + body, encoding="utf-8", newline="\n")
        for index, source in enumerate((target, without_header)):
            with self.subTest(source=source.name):
                other = LogStore(self.folder / f"b{index}")
                self.assertEqual(other.import_adif(source)["imported"], len(rows))
                self.check(other, rows)

    def test_file_for_nexus_comes_back_exactly(self):
        rows = own_rows(4, 500)
        source = self.folder / "nexus.adi"
        source.write_bytes(nexus_import_file(rows, "DA6IT"))
        store = LogStore(self.folder / "a")
        store.import_adif(source)
        self.check(store, rows)


class ForeignLengthTests(unittest.TestCase):
    def test_both_ways_of_counting_give_the_same_record(self):
        rnd = random.Random(5)
        for _ in range(3000):
            values = [rnd.choice(VALUES) for _ in range(rnd.randint(1, 6))]
            for field in (adif_field, adif_field_utf8):
                with self.subTest(field=field.__name__, values=values):
                    got = parse_foreign_adif("x<EOH>" + record(values, field))
                    # A blank after the only umlaut cannot be told from a separator.
                    self.assertEqual([{k: v.rstrip() for k, v in fields.items()} for fields in got],
                                     [{k: v.rstrip() for k, v in expected(values).items()}])

    def test_the_field_after_an_umlaut_is_not_lost(self):
        text = "<CALL:6>DL1ABC<NAME:5>Jörg<QTH:5>Köln<BAND:3>20m<EOR>"
        self.assertEqual(parse_foreign_adif(text), [{"CALL": "DL1ABC", "NAME": "Jörg", "QTH": "Köln", "BAND": "20m"}])

    def test_separated_fields_keep_every_field(self):
        for separator in (" ", "\n", "\r\n"):
            for field in (adif_field, adif_field_utf8):
                values = ["Jörg Müller", "Владимир Иванов", "é" * 40]
                got = parse_foreign_adif("x<EOH>" + record(values, field, separator))[0]
                self.assertEqual({k: v.rstrip() for k, v in got.items()}, expected(values))

    def test_byte_length_of_the_last_field(self):
        self.assertEqual(parse_foreign_adif("<CALL:4>DL1A<NAME:5>Jörg<EOR>"), [{"CALL": "DL1A", "NAME": "Jörg"}])

    def test_wrong_lengths_do_not_fail(self):
        for text in ("<NAME:99999999>Jörg<EOR>", "<NAME:0>Jörg<CALL:4>DL1A<EOR>", "<NAME:2>Jörg<CALL:4>DL1A<EOR>",
                     "<NAME:3>öää\ud800ö<EOR>", "<NAME:1>ö"):
            with self.subTest(text=text):
                parse_foreign_adif(text)

    def test_the_header_decides(self):
        # Alone, this value could be read both ways.
        record_text = "<CALL:4>DL1A<NAME:5>Jörg <EOR>"
        for header, name in (("<PROGRAMID:5>Nexus<EOH>", "Jörg"), ("<APP_NEXUS_MIRROR:2>30<EOH>", "Jörg"),
                             (adif_header(), "Jörg "), ("<PROGRAMID:22>DA6IT.de OfflineLogger<EOH>", "Jörg ")):
            with self.subTest(header=header):
                self.assertEqual(parse_foreign_adif(header + record_text)[0]["NAME"], name)

    def test_mirror_of_nexus_always_counts_bytes(self):
        text = "<APP_NEXUS_MIRROR:2>45\n<EOH><CALL:4>DL1A<NAME:5>Jörg;<EOR>"
        self.assertEqual(parse_foreign_adif(text)[0]["NAME"], "Jörg")

    def test_the_file_decides_for_a_record_that_fits_both_ways(self):
        # Read as characters, the name would take in the complete next field.
        double = ("<APP_AFUTOOLS_ID:1>x<CALL:6>DL1ABC" + adif_field_utf8("NAME", 'Александр "ALEX" Лизоркин')
                  + "<OPERATOR:5>DA6IT<QTH:3>END<EOR>\n")
        text = "<PROGRAMID:4>Test<EOH>" + record(["Jörg", "Köln"], adif_field_utf8) + double
        self.assertEqual(parse_foreign_adif(text)[1]["OPERATOR"], "DA6IT")

    def test_one_log_written_by_two_programs(self):
        values = ["Jörg Müller", "Grüße <3", "Köln"]
        text = "log<EOH>" + (record(values, adif_field_utf8) * 5 + record(values, adif_field)) * 2
        self.assertEqual(parse_foreign_adif(text), [expected(values)] * 12)

    def test_wsjtx_log_with_byte_lengths(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "wsjtx_log.adi"
            for encoding, field in (("utf-8", adif_field_utf8), ("utf-8", adif_field), ("latin-1", adif_field)):
                path.write_bytes(("x<EOH>" + record(["Jörg", "Köln"], field)).encode(encoding))
                with self.subTest(encoding=encoding, field=field.__name__):
                    qso = read_wsjtx_qsos(path)[0]
                    self.assertEqual((qso["adif_extra"]["X_0"], qso["adif_extra"]["X_1"], qso["qth"]),
                                     ("Jörg", "Köln", "END"))

    def test_own_file_is_read_and_written_unchanged(self):
        with tempfile.TemporaryDirectory() as folder:
            store = LogStore(Path(folder))
            rows = [{"local_id": f"id{i}", "call": f"DL{i}ABC", "qso_date": "2026-10-01", "time_on": f"12{i:02d}00",
                     "band": "20m", "mode": "SSB", "name": value, "qth": "Köln", "comment": f"{value}|ß"}
                    for i, value in enumerate(VALUES)]
            text = adif_header() + "".join(qso_to_adif_record(row) for row in rows)
            store.canonical_path.write_text(text, encoding="utf-8", newline="\n")
            store = LogStore(Path(folder))
            by_id = {q["local_id"]: q for q in store.scan()}
            for row in rows:
                self.assertEqual([by_id[row["local_id"]][k] for k in ("name", "qth", "comment")],
                                 [row[k] for k in ("name", "qth", "comment")])
            store.update("id0", by_id["id0"])
            self.assertIn("<NAME:4>Jörg", store.canonical_path.read_text(encoding="utf-8"))

    def test_udp_adif_with_byte_lengths(self):
        text = "<CALL:6>DL1ABC<NAME:5>Jörg<QSO_DATE:8>20261220<TIME_ON:6>120000<BAND:3>20m<MODE:3>FT8<EOR>"
        qso = decode_udp_datagram(text.encode("utf-8")).qsos[0]
        self.assertEqual((qso["name"], qso["qso_date"]), ("Jörg", "2026-12-20"))

    def test_byte_files_are_parsed_in_linear_time(self):
        def seconds(count: int) -> float:
            text = "x<EOH>" + record(["Владимир Иванов", "Jörg", "é" * 40], adif_field_utf8) * count
            best = 9.0
            for _ in range(3):
                started = time.perf_counter()
                self.assertEqual(len(parse_foreign_adif(text)), count)
                best = min(best, time.perf_counter() - started)
            return best

        small, large = seconds(1000), seconds(4000)
        self.assertLess(large, max(small, 0.005) * 10)

    def test_odd_input_is_parsed_in_linear_time(self):
        n = 40_000
        started = time.perf_counter()
        for text in ("<A:9999999>ä" * n, "<A:3>ää " * n + " " * n, f"<A:{2 * n}>" + "ä" * n + "<" * n, "<A:3>ä<" * n):
            parse_foreign_adif(text + "<EOR>")
        self.assertLess(time.perf_counter() - started, 5.0)


if __name__ == "__main__":
    unittest.main()
