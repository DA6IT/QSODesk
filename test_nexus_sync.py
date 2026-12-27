"""Two-way sync with the Nexus logbook against a stand-in for Nexus."""
from __future__ import annotations

import gc
import os
import re
import socket
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

import feature_nexus_data as data
from external_logging import decode_udp_datagram
from feature_nexus_data import (
    Contact, NexusNotReady, NexusSettings, base_call, build_datagram, discover_nexus_logs, format_nexus_result, is_nexus_client,
    load_nexus_settings, read_nexus_log, read_shared_bytes, save_nexus_settings,
)
from feature_nexus_engine import MAX_OPEN_FOR_UDP, SEND_LIMIT, NexusEngine, NexusMemory, send_datagram
from local_ports import local_udp_port_used
from logger_core import LogStore, MetadataDB, ProfileManager, SyncEngine, qso_hash

OWN = "DA6IT"
START = 1_798_300_000  # 26 December 2026, UTC
KEPT = set(data.NEXUS_FIELDS)


def adif_time(when: int) -> tuple[str, str]:
    return time.strftime("%Y%m%d", time.gmtime(when)), time.strftime("%H%M%S", time.gmtime(when))


def byte_field(name: str, value: str) -> str:
    return f"<{name}:{len(value.encode('utf-8'))}>{value}" if value else ""


def read_bytes_adif(raw: bytes) -> tuple[dict[str, str], list[dict[str, str]]]:
    """Independent reader that counts bytes, as Nexus does."""
    header, records, fields, pos = {}, [], {}, 0
    tag = re.compile(rb"<([^<>:]+)(?::(\d+)[^<>]*)?>")
    while True:
        match = tag.search(raw, pos)
        if match is None:
            return header, records
        name, pos = match.group(1).decode().upper(), match.end()
        if match.group(2) is None:
            if name == "EOH":
                header, fields = fields, {}
            elif name == "EOR":
                records.append(fields)
                fields = {}
            continue
        length = int(match.group(2))
        fields[name] = raw[pos:pos + length].decode("utf-8")
        pos += length


class FakeNexus:
    """Receiving rules and log.adi of Nexus 1.26.3 (behaviour only)."""

    def __init__(self, folder: Path, clock) -> None:
        self.path = folder / "tempo" / "log.adi"
        self.path.parent.mkdir(parents=True)
        self.clock = clock
        self.records: list[dict[str, str]] = []
        self.counter = self.writes = 0
        self.tokens, self.tokens_at = 30.0, clock()
        self.received = self.dropped_by_rate = 0
        self.lose_next = 0
        self.up = True
        self.write()

    # -- the log
    def add(self, fields: dict[str, str]) -> dict[str, str]:
        self.counter += 1
        self.records.append({**fields, "APP_NEXUS_ID": f"00000000:00000000000000aa:{self.counter}"})
        return self.records[-1]

    def log_qso(self, call: str, when: int = START, **fields: str) -> dict[str, str]:
        date, clock = adif_time(when)
        record = self.add({"CALL": call, "QSO_DATE": date, "TIME_ON": clock, "BAND": "20m", "FREQ": "14.074",
                           "MODE": "FT8", "RST_SENT": "-05", "RST_RCVD": "-07", "STATION_CALLSIGN": OWN, **fields})
        self.write()
        return record

    def delete(self, call: str) -> None:
        self.records = [r for r in self.records if r["CALL"] != call]
        self.write()

    def calls(self) -> list[str]:
        return sorted(r["CALL"] for r in self.records)

    def write(self) -> None:
        body = "\n" + "".join(
            "".join(byte_field(k, v) for k, v in r.items()) + "<EOR>\n" for r in self.records)
        size = str(len(body.encode("utf-8")))
        text = f"Nexus logbook\n<PROGRAMID:5>Nexus\n{byte_field('APP_NEXUS_MIRROR', size)}\n<EOH>{body}"
        temporary = self.path.with_suffix(".tmp")
        temporary.write_bytes(text.encode("utf-8"))
        os.replace(temporary, self.path)
        # One microsecond per write (NTFS stores steps of 100 ns), never in the future.
        self.writes += 1
        stamp = int(self.clock() * 1e9) - 1_000_000 + self.writes * 1000
        os.utime(self.path, ns=(stamp, stamp))

    # -- the contact port
    def _token(self) -> bool:
        now = self.clock()
        self.tokens = min(30.0, self.tokens + (now - self.tokens_at) * 10 / 60)
        self.tokens_at = now
        if self.tokens < 1:
            self.dropped_by_rate += 1
            return False
        self.tokens -= 1
        return True

    def take(self, _port: int, raw: bytes) -> None:
        self.received += 1
        if self.lose_next:
            self.lose_next -= 1
            return
        if len(raw) > 4096:
            return
        header, records = read_bytes_adif(raw)
        if header.get("PROGRAMID") == "Nexus" or len(records) > 5:
            return
        for sent in records:
            if not self._token():
                return
            if sent.get("STATION_CALLSIGN", OWN) != OWN:
                continue
            fields = {k: re.sub(r"[<>\x00-\x1f]", "", v)[:256] for k, v in sent.items() if k in KEPT}
            when = self._when(fields)
            if any(base_call(r["CALL"]) == base_call(fields["CALL"]) and r["BAND"].lower() == fields["BAND"].lower()
                   and self._mode(r) == self._mode(fields) and abs(self._when(r) - when) <= 300 for r in self.records):
                continue
            self.add({**fields, "APP_NEXUS_VIA": header.get("PROGRAMID", "")})
        self.write()

    @staticmethod
    def _mode(fields: dict[str, str]) -> str:
        """FT4, JS8 ... are modes of their own in Nexus, a sideband is not."""
        submode = fields.get("SUBMODE", "")
        return submode if submode in ("FT2", "FT4", "FST4", "FST4W", "JS8", "JTTY", "Q65") else fields["MODE"]

    @staticmethod
    def _when(fields: dict[str, str]) -> int:
        return Contact.of({"qso_date": fields["QSO_DATE"], "time_on": fields["TIME_ON"]}).when or 0


class NexusCase(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.time = float(START + 50_000)
        self.nexus = FakeNexus(self.root, lambda: self.time)
        self.store = LogStore(self.root / "logs")
        self.db = MetadataDB(self.root / "metadata.db")
        self.addCleanup(self.db.close)
        self.db.set_setting("station_call", OWN)
        self.db.set_setting("operator_call", OWN)
        self.settings = NexusSettings(enabled=True, log_path=self.nexus.path)
        self.engine = self.new_engine()

    def new_engine(self) -> NexusEngine:
        return NexusEngine(
            self.store, self.db, now=lambda: self.time, send=self.nexus.take, running=lambda _port: self.nexus.up,
            settle_seconds=0, import_delay=0,
        )

    def save(self, call: str, when: int = START, **fields: str) -> dict:
        date, clock = adif_time(when)
        saved = self.store.add({
            "call": call, "qso_date": f"{date[:4]}-{date[4:6]}-{date[6:]}", "time_on": clock, "band": "20m",
            "freq": "14.074", "mode": "FT8", "rst_sent": "-10", "rst_rcvd": "-12", "station_call": OWN, **fields,
        })
        self.db.ensure_local(saved["local_id"], qso_hash(saved))
        return saved

    def delete_local(self, call: str) -> None:
        ids = self.store.delete_many([q["local_id"] for q in self.store.scan() if q["call"] == call])
        self.db.mark_pending_delete_many(ids)

    def run_sync(self, seconds: float = 0, **options):
        self.time += seconds
        return self.engine.run(self.settings, **options)

    def local_calls(self) -> list[str]:
        return sorted(q["call"] for q in self.store.scan())

    def assert_quiet(self, runs: int = 3) -> None:
        """Further runs, also after a restart, change nothing on either side."""
        before = (self.local_calls(), self.nexus.calls(), self.nexus.received)
        for index in range(runs):
            if index == 1:
                self.engine = self.new_engine()
            result = self.run_sync(24 * 3600)
            self.assertEqual((result.problem, result.imported, result.sent), ("", 0, 0), result)
        self.assertEqual((self.local_calls(), self.nexus.calls(), self.nexus.received), before)


class SyncTests(NexusCase):
    def test_both_directions_and_three_quiet_runs(self):
        self.nexus.log_qso("OE1ABC", NAME="Jörg Müller", QTH="Köln", COUNTRY="Österreich")
        self.save("DL1XYZ", START + 3600, name="Łukasz", qth="Düsseldorf", mode="FT4", notes="privat")
        result = self.run_sync()
        self.assertEqual((result.imported, result.sent, result.waiting), (1, 1, 1))
        imported = next(q for q in self.store.scan() if q["call"] == "OE1ABC")
        self.assertEqual((imported["name"], imported["qth"], imported["country"]), ("Jörg Müller", "Köln", "Österreich"))
        self.assertFalse([k for k in imported["adif_extra"] if k.startswith("APP_")])
        self.assertEqual(self.db.get_meta(imported["local_id"])["status"], "local_only")  # goes to Wavelog as usual
        arrived = next(r for r in self.nexus.records if r["CALL"] == "DL1XYZ")
        self.assertEqual(
            (arrived["NAME"], arrived["QTH"], arrived["MODE"], arrived["SUBMODE"], arrived["APP_NEXUS_VIA"]),
            ("Łukasz", "Düsseldorf", "MFSK", "FT4", "DA6IT QSODesk"))
        self.assertNotIn("NOTES", arrived)
        self.assertEqual(self.run_sync(8).waiting, 0)
        self.assert_quiet()
        self.assertEqual((self.local_calls(), self.nexus.calls()), (["DL1XYZ", "OE1ABC"],) * 2)

    def test_live_qso_from_nexus_is_not_sent_back(self):
        saved = self.save("OE1ABC")
        self.engine.note_from_nexus(saved)  # UDP came first, log.adi follows
        self.assertEqual(self.run_sync().sent, 0)
        self.nexus.log_qso("OE1ABC")
        self.assert_quiet()
        self.assertEqual((len(self.store.scan()), self.nexus.received), (1, 0))

    def test_live_qso_deleted_before_log_adi_shows_it(self):
        self.engine.note_from_nexus(self.save("OE1ABC"))
        self.delete_local("OE1ABC")
        self.nexus.log_qso("OE1ABC")
        self.assert_quiet()
        self.assertEqual(self.local_calls(), [])

    def test_second_contact_after_ten_minutes_stays(self):
        self.nexus.log_qso("OE1ABC")
        self.nexus.log_qso("OE1ABC", START + 600)
        self.save("DL1XYZ")
        self.save("DL1XYZ", START + 600)
        self.assertEqual(self.run_sync().imported, 2)
        self.run_sync(8)
        self.assert_quiet()
        self.assertEqual(self.local_calls(), ["DL1XYZ"] * 2 + ["OE1ABC"] * 2)
        self.assertEqual(self.nexus.calls(), self.local_calls())

    def test_second_contact_in_nexus_with_the_first_one_known(self):
        self.save("OE1ABC")
        self.nexus.log_qso("OE1ABC")
        self.run_sync()
        self.nexus.log_qso("OE1ABC", START + 600, RST_SENT="-10", RST_RCVD="-12")
        self.assertEqual(self.run_sync(60).imported, 1)
        self.assert_quiet()

    def test_repeated_logs_of_one_contact_are_one_qso(self):
        for offset, report in ((0, "-05"), (80, "-06"), (160, "-05")):
            self.nexus.log_qso("OE1ABC", START + offset, RST_SENT=report)
        self.assertEqual(self.run_sync().imported, 1)
        self.assert_quiet()
        self.assertEqual(len(self.store.scan()), 1)

    def test_deleted_here_does_not_come_back(self):
        self.nexus.log_qso("OE1ABC")
        self.save("DL1XYZ")
        self.run_sync()
        self.run_sync(8)
        self.delete_local("OE1ABC")
        self.delete_local("DL1XYZ")
        self.assert_quiet()
        # A new Nexus database hands out new ids for the same contacts.
        for record in self.nexus.records:
            record["APP_NEXUS_ID"] = "~" + record["APP_NEXUS_ID"]
        self.nexus.write()
        self.assert_quiet()
        self.assertEqual(self.local_calls(), [])

    def test_deleted_while_on_its_way_to_nexus(self):
        self.save("DL1XYZ")
        self.assertEqual(self.run_sync().sent, 1)
        self.delete_local("DL1XYZ")
        self.assert_quiet()
        self.assertEqual(self.local_calls(), [])

    def test_deleted_here_before_the_first_run(self):
        saved = self.save("OE1ABC")
        self.nexus.log_qso("OE1ABC", APP_AFUTOOLS_ID=saved["local_id"])
        self.delete_local("OE1ABC")
        self.assert_quiet()
        self.assertEqual(self.local_calls(), [])

    def test_deleted_in_nexus_is_not_sent_again(self):
        self.nexus.log_qso("OE1ABC")
        self.save("DL1XYZ")
        self.run_sync()
        self.run_sync(8)
        self.nexus.delete("OE1ABC")
        self.nexus.delete("DL1XYZ")
        self.assert_quiet()
        self.assertEqual((self.nexus.calls(), self.local_calls()), ([], ["DL1XYZ", "OE1ABC"]))

    def test_many_entries_vanish_from_nexus(self):
        for index in range(40):
            self.nexus.log_qso(f"OE{index % 10}A{chr(65 + index // 10)}{chr(65 + index % 26)}", START + index * 900)
        self.assertEqual(self.run_sync().imported, 40)
        self.nexus.records = self.nexus.records[:1]
        self.nexus.write()
        self.assert_quiet()
        self.assertEqual(len(self.store.scan()), 40)

    def test_edits_stay_where_they_are_made(self):
        self.nexus.log_qso("OE1ABC")
        saved = self.save("DL1XYZ")
        self.assertEqual(self.run_sync().sent, 1)
        self.store.update(saved["local_id"], {**saved, "call": "DL1XYY"})  # before Nexus confirmed it
        self.run_sync(8)
        self.nexus.records[0]["CALL"] = "OE1ABD"
        self.nexus.write()
        self.assert_quiet()
        self.assertEqual((self.local_calls(), self.nexus.calls()), (["DL1XYY", "OE1ABC"], ["DL1XYZ", "OE1ABD"]))

    def test_edited_after_a_lost_datagram(self):
        saved = self.save("DL1XYZ")
        self.nexus.lose_next = 1
        self.run_sync()
        self.store.update(saved["local_id"], {**saved, "call": "DL1XYY"})
        self.assertEqual(self.run_sync(3600).sent, 0)  # did the first version arrive? log.adi cannot say yet
        self.nexus.log_qso("OE1ABC", START + 7200)
        self.assertEqual(self.run_sync(60).sent, 1)
        self.run_sync(8)
        self.assert_quiet()
        self.assertEqual(self.nexus.calls(), ["DL1XYY", "OE1ABC"])

    def test_station_calls_own_call_and_incomplete_entries(self):
        self.nexus.log_qso("OE1ABC", STATION_CALLSIGN="")
        self.nexus.log_qso("OE2ABC", STATION_CALLSIGN="DK0GN")
        self.nexus.log_qso(OWN, STATION_CALLSIGN="")
        self.nexus.log_qso("OE3ABC", TIME_ON="")
        self.save("DL1XYZ", station_call="DK0GN")
        self.save(OWN)
        result = self.run_sync()
        self.assertEqual((result.imported, result.skipped_station, result.skipped_own, result.invalid), (1, 1, 1, 1))
        self.assertEqual(next(q for q in self.store.scan() if q["call"] == "OE1ABC")["station_call"], OWN)
        self.assertEqual(result.sent, 0)
        self.assert_quiet()

    def test_mfsk_without_submode(self):
        for index, mode in enumerate(("FT8", "FT4", "JTTY", "Q65")):
            self.save(f"DL{index}XYZ", START + index, mode=mode)
            self.nexus.log_qso(f"DL{index}XYZ", START + index, MODE="MFSK")
        self.nexus.log_qso("OE1ABC", MODE="MFSK")
        # An older double entry of a contact that has its partner already.
        self.nexus.log_qso("DL0XYZ", START + 30, MODE="MFSK", RST_SENT="+09")
        result = self.run_sync()
        self.assertEqual((result.imported, result.sent, result.repeats), (1, 0, 1))
        self.assert_quiet()

    def test_phone_contacts(self):
        self.save("DL1XYZ", mode="USB", rst_sent="59", rst_rcvd="59")
        self.save("DL2XYZ", mode="SSB", rst_sent="59", rst_rcvd="59", freq="14,250")
        self.nexus.log_qso("OE1ABC", MODE="SSB", SUBMODE="LSB")
        self.run_sync()
        self.run_sync(8)
        self.assert_quiet()
        self.assertEqual(self.nexus.calls(), ["DL1XYZ", "DL2XYZ", "OE1ABC"])

    def test_directions_can_be_switched_off(self):
        self.nexus.log_qso("OE1ABC")
        self.save("DL1XYZ")
        self.settings = NexusSettings(True, self.nexus.path, import_enabled=False, export_enabled=False)
        result = self.run_sync()
        self.assertEqual((result.imported, result.sent, result.open), (0, 0, 0))
        self.settings = NexusSettings(True, self.nexus.path, export_enabled=False)
        self.assertEqual((self.run_sync(60).imported, self.nexus.received), (1, 0))
        self.settings = NexusSettings(True, self.nexus.path, import_enabled=False)
        self.nexus.log_qso("OE2ABC")
        result = self.run_sync(60)
        self.assertEqual((result.imported, result.sent), (0, 1))

    def test_import_needs_permission(self):
        """Only a run that holds the shared sync lock may add QSOs."""
        self.nexus.log_qso("OE1ABC")
        self.assertEqual(self.run_sync(may_import=False).import_waiting, 1)
        self.assertEqual(self.local_calls(), [])
        self.assertTrue(self.engine.needs_run(self.settings))
        self.assertEqual(self.run_sync().imported, 1)

    def test_new_nexus_contact_waits_for_the_live_connection(self):
        self.engine.import_delay = 8
        self.run_sync()
        self.nexus.log_qso("OE1ABC")
        result = self.run_sync(2)
        self.assertEqual((result.imported, result.import_deferred), (0, 1))
        self.assertTrue(self.engine.needs_run(self.settings))
        self.assertEqual(self.run_sync(8).imported, 1)

    def test_qso_saved_while_comparing_is_not_doubled(self):
        self.nexus.log_qso("OE1ABC")
        add_to_store = self.engine._add_to_store

        def late(*args):
            self.save("OE1ABC")
            return add_to_store(*args)

        with mock.patch.object(self.engine, "_add_to_store", late):
            self.assertEqual(self.run_sync().imported, 0)
        self.assertEqual(self.run_sync(60).refused, 0)
        self.assert_quiet()
        self.assertEqual(self.local_calls(), ["OE1ABC"])

    def test_log_adi_is_never_touched(self):
        self.nexus.log_qso("OE1ABC", NAME="Jörg")
        before = (self.nexus.path.read_bytes(), self.nexus.path.stat().st_mtime_ns,
                  sorted(p.name for p in self.nexus.path.parent.iterdir()))
        sent: list[bytes] = []
        self.engine.send = lambda _port, raw: sent.append(raw)
        self.save("DL1XYZ")
        for _ in range(3):
            self.run_sync(3600, manual=True)
        for name in ("log.adi", "log.sqlite3"):
            with self.assertRaises(ValueError):
                self.engine.save_import_file(self.settings, self.nexus.path.with_name(name))
        with self.assertRaises(ValueError):
            self.engine.save_import_file(self.settings, self.store.canonical_path)
        self.assertEqual(len(sent), 3)
        self.assertEqual((self.nexus.path.read_bytes(), self.nexus.path.stat().st_mtime_ns,
                          sorted(p.name for p in self.nexus.path.parent.iterdir())), before)


    def reports(self) -> list[tuple[str, str]]:
        return sorted((q["rst_sent"], q["rst_rcvd"]) for q in self.store.scan())

    def test_second_contacts_within_minutes_are_kept(self):
        for name, first, second, seconds in (
            ("FT8", {"TIME_OFF": adif_time(START + 300)[1]}, {"RST_SENT": "+03", "RST_RCVD": "+11"}, 380),
            ("FT8", {}, {"RST_SENT": "+03", "RST_RCVD": "+11"}, 30),
            ("CW", {"RST_SENT": "599", "RST_RCVD": "599"}, {"RST_SENT": "579", "RST_RCVD": "559"}, 280),
            ("SSB", {"RST_SENT": "59", "RST_RCVD": "59"}, {"RST_SENT": "57", "RST_RCVD": "59"}, 60),
        ):
            for at_once in (True, False):
                call = f"OE{seconds % 9}{'A' if at_once else 'B'}{name[:2]}X".replace("8", "Q")
                with self.subTest(mode=name, seconds=seconds, at_once=at_once):
                    before = len(self.store.scan())
                    self.nexus.log_qso(call, MODE=name, **first)
                    if not at_once:
                        self.assertEqual(self.run_sync(60).imported, 1)
                    self.nexus.log_qso(call, START + seconds, MODE=name, **second)
                    self.assertEqual(self.run_sync(60).imported, 2 if at_once else 1)
                    self.assertEqual(len(self.store.scan()), before + 2)
        self.assert_quiet()

    def test_repeats_are_skipped_and_counted(self):
        # The same reports in any mode; up to 2 dB apart only in one chain of digital logs.
        self.nexus.log_qso("OE1ABC", MODE="CW", RST_SENT="599", RST_RCVD="599")
        self.nexus.log_qso("OE1ABC", START + 200, MODE="CW", RST_SENT="599", RST_RCVD="599")
        self.nexus.log_qso("OE2ABC")
        self.nexus.log_qso("OE2ABC", START + 60, RST_SENT="-07", RST_RCVD="-05")
        self.nexus.log_qso("OE3ABC")
        self.nexus.log_qso("OE3ABC", START + 200, RST_SENT="-07", RST_RCVD="-05")
        self.nexus.log_qso("OE4ABC")
        self.nexus.log_qso("OE4ABC", START + 60, RST_SENT="-08")
        result = self.run_sync()
        self.assertEqual((result.imported, result.repeats), (6, 2))
        self.assertEqual(self.local_calls(), ["OE1ABC", "OE2ABC", "OE3ABC", "OE3ABC", "OE4ABC", "OE4ABC"])
        self.assertIn("2 Wiederholungen in Nexus übersprungen", format_nexus_result(self.engine.last_result(), str))
        self.assert_quiet()
        self.assertEqual(self.run_sync().repeats, 2)

    def test_each_qso_has_one_partner(self):
        """The QSO here belongs to the second Nexus record, not to both or the nearer one."""
        self.save("OE1ABC", START + 130, rst_sent="+01", rst_rcvd="+02")
        self.nexus.log_qso("OE1ABC", START + 100, RST_SENT="-15", RST_RCVD="-16")
        self.nexus.log_qso("OE1ABC", START + 230, RST_SENT="+01", RST_RCVD="+02")
        self.assertEqual(self.run_sync().imported, 1)
        self.assertEqual(self.reports(), [("+01", "+02"), ("-15", "-16")])
        self.assert_quiet()

    def test_app_id_names_the_partner(self):
        saved = self.save("OE1ABC", START + 100)
        self.nexus.log_qso("OE1ABC", START + 100, RST_SENT="+09", RST_RCVD="+09")
        self.nexus.log_qso("OE1ABC", START + 290, RST_SENT="-20", RST_RCVD="-21", APP_AFUTOOLS_ID=saved["local_id"])
        self.assertEqual(self.run_sync().imported, 1)
        self.assertEqual(self.reports(), [("+09", "+09"), ("-10", "-12")])
        self.assert_quiet()

    def test_pairs_nexus_treats_as_one_contact_are_not_imported(self):
        """More than 10 kHz apart, or one side portable: known on both sides."""
        self.save("DL1ABC", mode="SSB", freq="14.200", rst_sent="59", rst_rcvd="59")
        self.nexus.log_qso("DL1ABC", START + 30, MODE="SSB", FREQ="14.250", RST_SENT="57", RST_RCVD="58")
        self.save("DL2ABC", START + 20)
        self.nexus.log_qso("DL2ABC/P")
        result = self.run_sync()
        self.assertEqual((result.imported, result.sent, result.refused), (0, 0, 0))
        self.assert_quiet()
        self.assertEqual(self.local_calls(), ["DL1ABC", "DL2ABC"])

    def test_crash_while_remembering_an_edited_qso(self):
        saved = self.save("DL1ABX")
        self.assertEqual(self.run_sync().sent, 1)
        self.store.update(saved["local_id"], {**saved, "call": "DL1ABC"})
        with mock.patch.object(NexusMemory, "add_seen", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.run_sync(10)
        self.engine = self.new_engine()
        self.assertEqual(self.run_sync(10).imported, 0)
        self.assertEqual(self.local_calls(), ["DL1ABC"])
        self.assert_quiet()

    def test_qso_that_came_back_with_a_new_id_keeps_its_partner(self):
        """Lost outside of QSODesk and restored from Wavelog."""
        self.nexus.log_qso("OE1ABC")
        self.run_sync()
        (qso,) = self.store.scan()
        self.store.delete(qso["local_id"])
        self.save("OE1ABC", rst_sent=qso["rst_sent"], rst_rcvd=qso["rst_rcvd"])
        result = self.run_sync(60)
        self.assertEqual((result.imported, result.sent, result.refused), (0, 0, 0))
        self.nexus.log_qso("OE1ABC", START + 200, RST_SENT="+12", RST_RCVD="+13")
        self.assertEqual(self.run_sync(60).imported, 1)
        self.assert_quiet()

    def test_new_contact_after_the_first_was_deleted_in_nexus(self):
        self.nexus.log_qso("OE1ABC")
        self.run_sync()
        self.nexus.delete("OE1ABC")
        self.nexus.log_qso("OE1ABC", START + 200, RST_SENT="+12", RST_RCVD="+13")
        self.assertEqual(self.run_sync(60).imported, 1)
        self.assert_quiet()

    def wavelog(self) -> SyncEngine:
        remote = {
            "id": 7, "call": "OE1ABC", "band": "20m", "mode": "FT8", "submode": "", "freq": 14074000,
            "qso_date": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(START)), "station_id": 1,
            "rst_sent": "-05", "rst_rcvd": "-07",
        }
        client = mock.Mock(MAX_QSO_PAGES=1)
        client.token_info.return_value = {"scopes": []}
        client.stations.return_value = [{"id": 1, "callsign": OWN}]
        client.list_qsos.return_value = [dict(remote)]
        client.iter_qso_pages.return_value = iter([[dict(remote)]])
        client.export_qsos_adif.return_value = []
        client.list_confirmations.return_value = []
        client.get_qso.return_value = dict(remote)
        client.patch_qso.return_value = dict(remote)
        return SyncEngine(self.store, self.db, client)

    def assert_one_qso_everywhere(self) -> None:
        self.assertEqual(self.local_calls(), ["OE1ABC"])
        (qso,) = self.store.scan()
        self.assertEqual(self.db.get_meta(qso["local_id"])["wavelog_id"], 7)
        self.assert_quiet()
        self.wavelog().sync(1)
        self.assertEqual((self.local_calls(), self.nexus.received), (["OE1ABC"], 0))

    def test_qso_from_nexus_then_from_wavelog(self):
        self.nexus.log_qso("OE1ABC")
        self.assertEqual(self.run_sync().imported, 1)
        self.wavelog().sync(1)
        self.assert_one_qso_everywhere()

    def test_qso_from_wavelog_then_from_nexus(self):
        self.wavelog().sync(1)
        self.assertEqual(self.local_calls(), ["OE1ABC"])
        self.nexus.log_qso("OE1ABC")
        self.assertEqual(self.run_sync().imported, 0)
        self.assert_one_qso_everywhere()


class DeliveryTests(NexusCase):
    def test_lost_datagrams_are_sent_again(self):
        self.save("DL1XYZ")
        self.nexus.lose_next = 2
        self.assertEqual(self.run_sync().sent, 1)
        self.assertEqual(self.run_sync(30).sent, 0)
        self.assertEqual(self.run_sync(100).sent, 1)
        self.assertEqual(self.run_sync(300).sent, 0)
        self.assertEqual(self.run_sync(400).sent, 1)
        self.assertEqual(self.run_sync(8).waiting, 0)
        self.assert_quiet()

    def test_attempts_are_limited_and_a_manual_run_starts_over(self):
        self.save("DL1XYZ")
        self.nexus.lose_next = 99
        for _ in range(30):
            self.run_sync(24 * 3600)
        self.assertEqual(self.nexus.received, 5)
        self.assertEqual(self.run_sync(3600).failed, 1)
        self.nexus.lose_next = 0
        self.assertEqual(self.run_sync(3600, manual=True).sent, 1)
        self.run_sync(8)
        self.assert_quiet()

    def test_nothing_is_sent_while_nexus_is_not_running(self):
        self.save("DL1XYZ")
        self.nexus.up = False
        result = self.run_sync()
        self.assertEqual((result.sent, result.open, result.running, self.nexus.received), (0, 1, False, 0))
        self.assertFalse(self.engine.needs_run(self.settings))
        self.nexus.up = True
        self.time += 30
        self.assertTrue(self.engine.needs_run(self.settings))
        self.assertEqual(self.run_sync().sent, 1)

    def test_own_rate_stays_below_the_limit_of_nexus(self):
        for index in range(MAX_OPEN_FOR_UDP):
            self.save(f"DL1A{chr(65 + index)}", START + index * 1000)
        per_run = [self.run_sync(10).sent for _ in range(40)]
        self.assertEqual(sum(per_run), MAX_OPEN_FOR_UDP)
        for start in range(35):
            self.assertLessEqual(sum(per_run[start:start + 6]), SEND_LIMIT)
        self.assertEqual((self.nexus.dropped_by_rate, len(self.nexus.records)), (0, MAX_OPEN_FOR_UDP))
        self.assert_quiet()

    def test_many_missing_contacts_go_into_a_file(self):
        for index in range(MAX_OPEN_FOR_UDP + 1):
            self.save(f"DL1A{chr(65 + index)}", START + index * 1000, name="Jörg", comment="Köln ß")
        result = self.run_sync()
        self.assertEqual((result.offer, result.sent, self.nexus.received), (26, 0, 0))
        self.assertIn("26 QSOs fehlen in Nexus", format_nexus_result(self.engine.last_result(), str))
        target = self.root / "for-nexus.adi"
        self.assertEqual(self.engine.save_import_file(self.settings, target), 26)
        # New contacts are sent although the file was not read in yet.
        self.save("OE1ABC", START + 99_000)
        result = self.run_sync()
        self.assertEqual((result.offer, result.filed, result.sent), (0, 26, 1))
        _header, records = read_bytes_adif(target.read_bytes())
        self.assertEqual({(r["NAME"], r["COMMENT"]) for r in records}, {("Jörg", "Köln ß")})
        for record in records:
            self.nexus.add(record)
        self.nexus.write()
        self.assertEqual(self.run_sync(60).filed, 0)
        self.assert_quiet()
        self.assertEqual(len(self.store.scan()), 27)

    def test_whole_logbook_for_a_new_nexus(self):
        self.save("DL1XYZ")
        self.run_sync()
        self.run_sync(8)
        target = self.root / "all.adi"
        self.assertEqual(self.engine.save_import_file(self.settings, target), 0)
        self.assertFalse(target.exists())
        self.assertEqual(self.engine.save_import_file(self.settings, target, everything=True), 1)
        self.assert_quiet()

    def test_contact_nexus_refuses_as_duplicate_is_not_sent_forever(self):
        self.nexus.log_qso("OE1ABC")
        self.save("OE1ABC/P", START + 100)
        self.assertEqual(self.run_sync().sent, 0)

    def test_contacts_nexus_refuses_are_counted_and_not_sent_again(self):
        self.save("DL1ABC")
        self.save("DL1ABC", START + 200, rst_sent="+01", rst_rcvd="+02")
        self.run_sync()
        result = self.run_sync(8)
        self.assertEqual((result.refused, result.waiting, result.failed), (1, 0, 0))
        self.assertIn("1 von Nexus als doppelt abgelehnt", format_nexus_result(self.engine.last_result(), str))
        self.assert_quiet()
        self.assertEqual(self.run_sync(manual=True).refused, 1)
        self.assertEqual(len(self.nexus.records), 1)
        # The start time was wrong: now it is a contact Nexus takes.
        second = next(q for q in self.store.scan() if q["rst_sent"] == "+01")
        self.store.update(second["local_id"], {**second, "time_on": adif_time(START + 900)[1]})
        self.assertEqual(self.run_sync(60).sent, 1)
        self.assertEqual(self.run_sync(8).refused, 0)
        self.assertEqual(len(self.nexus.records), 2)
        self.assert_quiet()

    def test_ft4_beside_js8_is_sent(self):
        self.nexus.log_qso("DL1ABC", MODE="MFSK", SUBMODE="JS8")
        self.save("DL1ABC", START + 120, mode="FT4")
        self.assertEqual(self.run_sync().sent, 1)
        self.assertEqual(len(self.nexus.records), 2)
        self.run_sync(8)
        self.assert_quiet()

    def test_nothing_is_sent_while_log_adi_is_frozen(self):
        """Changed by another program: Nexus no longer shows there what it received."""
        self.save("DL1ABC")
        with open(self.nexus.path, "ab") as handle:
            handle.write(b"<CALL:5>DL9ZZ<EOR>\n")
        os.utime(self.nexus.path, (self.time - 500, self.time - 500))
        for _ in range(3):
            result = self.run_sync(3600, manual=True)
            self.assertEqual((result.sent, result.foreign_change), (0, True))
        self.assertEqual(self.nexus.received, 0)
        self.nexus.write()
        self.assertEqual(self.run_sync(60).sent, 1)

    def test_qso_deleted_during_the_run_is_not_sent(self):
        self.save("DL1ABC")
        self.save("DL2ABC", START + 900)

        def running(_port):
            self.delete_local("DL1ABC")
            return True

        self.engine.running = running
        self.assertEqual(self.run_sync().sent, 1)
        self.assertEqual(self.nexus.calls(), ["DL2ABC"])

    def test_log_folder_is_no_place_for_the_file(self):
        self.save("DL1ABC")
        self.save("DL2ABC", START + 900)
        inside = self.store.log_dir / "qsodesk-nexus.adi"
        with self.assertRaisesRegex(ValueError, "Logordner"):
            self.engine.save_import_file(self.settings, inside)
        with self.assertRaisesRegex(ValueError, "Logordner"):
            self.store.export_adif(inside)
        self.store.export_adif(self.root / "export.adi")
        self.delete_local("DL2ABC")
        self.assertEqual([q["call"] for q in LogStore(self.store.log_dir).scan()], ["DL1ABC"])

    def test_qso_still_being_completed_is_held_back(self):
        saved = self.save("DL1XYZ")
        self.assertEqual(self.run_sync(hold=[saved["local_id"]]).sent, 0)
        self.assertTrue(self.engine.needs_run(self.settings))
        self.assertEqual(self.run_sync().sent, 1)

    def test_datagram_format(self):
        qso = {"local_id": "x", "call": "dl1abc", "qso_date": "2026-12-20", "time_on": "120000", "band": "20m",
               "mode": "FT8", "freq": "14,074", "name": "Jörg <x>\n", "comment": "ß" * 5000, "notes": "privat",
               "adif_extra": {"LOTW_QSL_RCVD": "Y", "IOTA": "EU-005", **{k: "ä" * 256 for k in KEPT - {"IOTA"}}}}
        raw = build_datagram(qso, OWN)
        self.assertLessEqual(len(raw), 4096)
        header, (record,) = read_bytes_adif(raw)
        self.assertEqual(header, {"PROGRAMID": "DA6IT QSODesk"})
        self.assertLessEqual(set(record), KEPT)
        self.assertEqual((record["CALL"], record["FREQ"], record["STATION_CALLSIGN"], record["IOTA"]),
                         ("DL1ABC", "14.074", OWN, "EU-005"))
        self.assertEqual(read_bytes_adif(build_datagram({**qso, "adif_extra": {}}, OWN))[1][0]["NAME"], "Jörg x")

    def test_real_socket(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as listener:
            listener.bind(("127.0.0.1", 0))
            listener.settimeout(5)
            port = listener.getsockname()[1]
            self.assertTrue(local_udp_port_used(port))
            self.assertEqual(listener.recv(100), b"")  # the probe is empty and therefore ignored
            self.engine.send, self.engine.running = send_datagram, local_udp_port_used
            self.settings = NexusSettings(True, self.nexus.path, port=port)
            self.save("DL1XYZ", name="Jörg")
            self.assertEqual(self.run_sync().sent, 1)
            packets = [listener.recv(5000), listener.recv(5000)]
            self.nexus.take(port, packets[1])
        self.assertEqual((packets[0], self.nexus.records[0]["NAME"]), (b"", "Jörg"))
        self.assertFalse(local_udp_port_used(port))


class ReadingTests(NexusCase):
    def problem(self, now: float | None = None) -> str:
        try:
            read_nexus_log(self.nexus.path, now=now or self.time)
        except NexusNotReady as exc:
            return exc.code
        return ""

    def test_missing_empty_and_half_written_files_change_nothing(self):
        for call in ("OE1ABC", "OE2ABC", "OE3ABC"):
            self.nexus.log_qso(call, NAME="Jörg")
        whole = self.nexus.path.read_bytes()
        self.save("DL1XYZ")
        for size in (0, 5, 60, len(whole) // 2, len(whole) - 3, None):
            if size is None:
                self.nexus.path.unlink()
            else:
                self.nexus.path.write_bytes(whole[:size])
            with self.subTest(size=size):
                result = self.run_sync()
                self.assertTrue(result.problem)
                self.assertEqual((self.local_calls(), self.nexus.received), (["DL1XYZ"], 0))
                self.assertNotIn("None", format_nexus_result(self.engine.last_result(), str))
        self.nexus.write()
        self.assertEqual(self.run_sync().imported, 3)

    def test_cut_at_a_record_boundary(self):
        for call in ("OE1ABC", "OE2ABC"):
            self.nexus.log_qso(call)
        raw = self.nexus.path.read_bytes()
        self.nexus.path.write_bytes(raw[:raw.index(b"<EOR>") + 6])
        os.utime(self.nexus.path, (self.time, self.time))
        self.assertEqual(self.problem(), "busy")
        # Left like this for a while: another program changed it for good.
        self.assertTrue(read_nexus_log(self.nexus.path, now=self.time + 120).foreign_change)

    def test_new_nexus_without_contacts_receives_qsos(self):
        self.save("DL1XYZ")
        self.assertEqual(self.run_sync().sent, 1)

    def test_file_still_changing_is_left_alone(self):
        self.nexus.log_qso("OE1ABC")
        with self.assertRaises(NexusNotReady):
            read_nexus_log(self.nexus.path, now=self.time + 0.5, settle_seconds=1.5)
        read_nexus_log(self.nexus.path, now=self.time + 2, settle_seconds=1.5)

    def test_wrong_file_wrong_port_missing_call(self):
        self.nexus.log_qso("OE1ABC")
        self.assertEqual(self.run_sync(own_udp_port=2239).problem, "own_port")
        self.save("DL1XYZ")
        good, self.settings = self.settings, NexusSettings(True, self.store.canonical_path)
        self.assertEqual(self.run_sync().problem, "own_file")
        self.settings = good
        self.db.set_setting("station_call", "")
        self.db.set_setting("operator_call", "")
        self.assertEqual(self.run_sync().problem, "no_call")
        self.assertEqual(self.local_calls(), ["DL1XYZ"])

    def test_unchanged_files_need_no_run(self):
        self.nexus.log_qso("OE1ABC")
        self.run_sync()
        self.run_sync()
        self.assertFalse(self.engine.needs_run(self.settings))
        self.nexus.log_qso("OE2ABC")
        self.assertTrue(self.engine.needs_run(self.settings))
        self.run_sync()
        self.run_sync()
        self.save("DL1XYZ")  # for example by the Wavelog sync
        self.assertTrue(self.engine.needs_run(self.settings))

    def test_reading_allows_replacing_the_file(self):
        """Nexus replaces log.adi at any time, also while it is being read."""
        self.nexus.log_qso("OE1ABC")
        self.assertEqual(read_shared_bytes(self.nexus.path), self.nexus.path.read_bytes())
        stop, failures = threading.Event(), []

        def reader():
            while not stop.is_set():
                try:
                    read_shared_bytes(self.nexus.path)
                except OSError as exc:
                    if sys.platform != "win32":  # Windows may report the moment of the swap
                        failures.append(exc)

        thread = threading.Thread(target=reader)
        thread.start()
        try:
            for index in range(50):
                try:
                    self.nexus.log_qso(f"OE{index % 10}ABC", START + index * 1000)
                except PermissionError as exc:
                    if sys.platform != "win32":
                        failures.append(exc)
        finally:
            stop.set()
            thread.join()
        self.assertEqual(failures, [])


class SettingsAndSourceTests(NexusCase):
    def test_off_by_default_and_not_copied_to_another_profile(self):
        self.assertEqual(load_nexus_settings(self.db), NexusSettings())
        manager = ProfileManager(self.root / "app", log_root=self.root / "profile-logs")
        first = MetadataDB(manager.metadata_path(manager.active_id))
        save_nexus_settings(first, NexusSettings(True, Path("/x/log.adi"), 2240, False, True))
        self.assertEqual(load_nexus_settings(first), NexusSettings(True, Path("/x/log.adi"), 2240, False, True))
        first.close()
        copy = MetadataDB(manager.metadata_path(manager.create("Kopie", duplicate_from=manager.active_id)["id"]))
        self.addCleanup(copy.close)
        self.assertEqual(
            sorted(manager.log_dirs()), sorted(manager.default_log_dir(p["id"]) for p in manager.list_profiles()))
        self.assertFalse(load_nexus_settings(copy).enabled)
        self.assertEqual(load_nexus_settings(copy).port, 2240)

    def test_port_is_checked(self):
        for value in ("", "x", "0", "70000"):
            with self.assertRaises(ValueError):
                data.parse_port(value)
        self.db.set_setting("nexus_sync_port", "kaputt")
        self.assertEqual(load_nexus_settings(self.db).port, 2239)

    def test_finding_the_logbook(self):
        with mock.patch.object(data, "nexus_config_root", return_value=self.root):
            self.assertEqual(discover_nexus_logs(), [self.nexus.path])
            other = self.root / "tempo-portable" / "log.adi"
            other.parent.mkdir()
            other.write_text("x", encoding="utf-8")
            (self.root / "temporary").mkdir()
            self.assertEqual(discover_nexus_logs(), [self.nexus.path, other])
        for platform, env, expected in (
            ("win32", {"APPDATA": "/roaming"}, Path("/roaming")),
            ("linux", {"XDG_CONFIG_HOME": "/xdg"}, Path("/xdg")),
            ("darwin", {"HOME": "/home/x", "USERPROFILE": "/home/x"}, Path("/home/x/.config")),
        ):
            with mock.patch.object(data.sys, "platform", platform), mock.patch.dict(os.environ, env, clear=True):
                self.assertEqual(data.nexus_config_root(), expected)

    def test_nexus_is_recognised_as_udp_source(self):
        self.assertTrue(is_nexus_client("Nexus") and is_nexus_client("Nexus - IC-7300"))
        self.assertFalse(is_nexus_client("WSJT-X") or is_nexus_client("Nexus2") or is_nexus_client(""))
        record = "<CALL:6>DL1ABC<QSO_DATE:8>20261220<TIME_ON:6>120000<BAND:3>20m<MODE:3>FT8<EOR>"
        for header, client in (("<PROGRAMID:5>Nexus\n<EOH>", "Nexus"), ("<programid:4>Test<eoh>", "Test"), ("", "")):
            self.assertEqual(decode_udp_datagram((header + record).encode()).client_id, client)


def tearDownModule() -> None:
    gc.collect()


if __name__ == "__main__":
    unittest.main()
