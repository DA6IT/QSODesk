from __future__ import annotations

import random
import tempfile
import time
import unittest
from pathlib import Path

from external_logging import decode_udp_datagram
from logger_core import LogStore, adif_field, adif_field_utf8, adif_header, parse_adif, qso_to_adif_record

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


class AdifLengthTests(unittest.TestCase):
    def test_both_ways_of_counting_give_the_same_record(self):
        rnd = random.Random(5)
        for _ in range(3000):
            values = [rnd.choice(VALUES) for _ in range(rnd.randint(1, 6))]
            for field in (adif_field, adif_field_utf8):
                with self.subTest(field=field.__name__, values=values):
                    self.assertEqual(parse_adif("x<EOH>" + record(values, field)), [expected(values)])

    def test_the_field_after_an_umlaut_is_not_lost(self):
        text = "<CALL:6>DL1ABC<NAME:5>Jörg<QTH:5>Köln<BAND:3>20m<EOR>"
        self.assertEqual(parse_adif(text), [{"CALL": "DL1ABC", "NAME": "Jörg", "QTH": "Köln", "BAND": "20m"}])

    def test_separated_fields_keep_every_field(self):
        for separator in (" ", "\n", "\r\n"):
            for field in (adif_field, adif_field_utf8):
                values = ["Jörg Müller", "Владимир Иванов", "é" * 40]
                got = parse_adif("x<EOH>" + record(values, field, separator))[0]
                self.assertEqual({k: v.rstrip() for k, v in got.items()}, expected(values))

    def test_byte_length_of_the_last_field(self):
        self.assertEqual(parse_adif("<CALL:4>DL1A<NAME:5>Jörg<EOR>"), [{"CALL": "DL1A", "NAME": "Jörg"}])

    def test_wrong_lengths_do_not_fail(self):
        for text in ("<NAME:99999999>Jörg<EOR>", "<NAME:0>Jörg<CALL:4>DL1A<EOR>", "<NAME:2>Jörg<CALL:4>DL1A<EOR>",
                     "<NAME:3>öää\ud800ö<EOR>", "<NAME:1>ö"):
            with self.subTest(text=text):
                parse_adif(text)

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
                self.assertEqual(len(parse_adif(text)), count)
                best = min(best, time.perf_counter() - started)
            return best

        small, large = seconds(1000), seconds(4000)
        self.assertLess(large, max(small, 0.005) * 10)


if __name__ == "__main__":
    unittest.main()
