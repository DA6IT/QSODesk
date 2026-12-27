"""Nexus (KD9TAW) logbook: settings, reading log.adi, matching, records to send.

Pure logic without Tk, database or log store.  Facts about Nexus 1.26.3 this
relies on:

* ``log.sqlite3`` is the logbook; ``log.adi`` beside it is a generated copy.
  When another program changes that copy, Nexus stops updating it.  It is only
  ever read here.
* ADIF lengths count UTF-8 bytes; every record carries a stable APP_NEXUS_ID.
* UDP port 2239 takes ADIF text (4096 bytes at most) and never answers.
"""
from __future__ import annotations

import os
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

from logger_core import (
    ADIF_BYTE_LENGTHS_FIELD, ADIF_SUBMODE_PARENTS, APP_ID_FIELD, VERSION, adif_field_utf8, adif_fields_to_qso,
    band_from_mhz, parse_foreign_adif_bytes, qso_to_adif_fields,
)
from qso_duplicates import DEFAULT_FREQUENCY_TOLERANCE_MHZ

NEXUS_LOG_NAME = "log.adi"
NEXUS_DEFAULT_PORT = 2239
NEXUS_MAX_DATAGRAM = 4096
NEXUS_MAX_VALUE = 256
# Nexus refuses a contact with the same station, band and mode this close to
# one it already has.
NEXUS_DUPLICATE_SECONDS = 300
# A copy of the logbook whose recorded length is wrong is accepted once it has
# been left alone this long (another program added to it).
FOREIGN_CHANGE_SECONDS = 60.0

SETTING_ENABLED = "nexus_sync_enabled"
SETTING_LOG_PATH = "nexus_sync_log_path"
SETTING_PORT = "nexus_sync_port"
SETTING_IMPORT = "nexus_sync_import"
SETTING_EXPORT = "nexus_sync_export"
SETTING_LAST_RESULT = "nexus_sync_last_result"

# The fields Nexus keeps of a contact received over UDP.
NEXUS_FIELDS = (
    "CALL", "QSO_DATE", "TIME_ON", "QSO_DATE_OFF", "TIME_OFF", "BAND", "BAND_RX", "FREQ", "FREQ_RX", "MODE",
    "SUBMODE", "RST_SENT", "RST_RCVD", "TX_PWR", "RX_PWR", "STATION_CALLSIGN", "OPERATOR", "GRIDSQUARE",
    "MY_GRIDSQUARE", "PROP_MODE", "SAT_NAME", "SAT_MODE", "CONTEST_ID", "STX", "SRX", "STX_STRING", "SRX_STRING",
    "POTA_REF", "SOTA_REF", "WWFF_REF", "MY_POTA_REF", "MY_SOTA_REF", "MY_WWFF_REF", "SIG", "SIG_INFO", "MY_SIG",
    "MY_SIG_INFO", "IOTA", "STATE", "CNTY", "DXCC", "CQZ", "ITUZ", "CONT", "ARRL_SECT", "CLASS", "VUCC_GRIDS",
    "MY_VUCC_GRIDS", "MY_STATE", "MY_CNTY", "NAME", "QTH", "MY_RIG", "MY_ANTENNA", "COMMENT",
)
_CALL_RE = re.compile(r"(?=[A-Z0-9/]*[A-Z])(?=[A-Z0-9/]*[0-9])[A-Z0-9/]{3,16}")


class NexusNotReady(Exception):
    """log.adi cannot be used right now; ``code`` says why.  Never an error dialog."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


# ---------- settings (per logger profile, like wsjtx_sync_*) ----------
@dataclass(frozen=True)
class NexusSettings:
    enabled: bool = False
    log_path: Path | None = None
    port: int = NEXUS_DEFAULT_PORT
    import_enabled: bool = True
    export_enabled: bool = True


def parse_port(value: Any) -> int:
    try:
        port = int(str(value).strip())
    except ValueError:
        port = 0
    if not 1 <= port <= 65535:
        raise ValueError("Der Nexus-Port muss eine Zahl zwischen 1 und 65535 sein.")
    return port


def load_nexus_settings(db) -> NexusSettings:
    path = str(db.get_setting(SETTING_LOG_PATH, "") or "").strip()
    try:
        port = parse_port(db.get_setting(SETTING_PORT, str(NEXUS_DEFAULT_PORT)))
    except ValueError:
        port = NEXUS_DEFAULT_PORT
    return NexusSettings(
        enabled=db.get_setting(SETTING_ENABLED, "0") == "1",
        log_path=Path(path).expanduser() if path else None,
        port=port,
        import_enabled=db.get_setting(SETTING_IMPORT, "1") == "1",
        export_enabled=db.get_setting(SETTING_EXPORT, "1") == "1",
    )


def save_nexus_settings(db, settings: NexusSettings) -> None:
    db.set_setting(SETTING_ENABLED, "1" if settings.enabled else "0")
    db.set_setting(SETTING_LOG_PATH, str(settings.log_path or ""))
    db.set_setting(SETTING_PORT, str(settings.port))
    db.set_setting(SETTING_IMPORT, "1" if settings.import_enabled else "0")
    db.set_setting(SETTING_EXPORT, "1" if settings.export_enabled else "0")


def nexus_config_root() -> Path:
    """Parent of the Nexus data folder (macOS uses ~/.config like Linux)."""
    if sys.platform == "win32":
        return Path(os.environ.get("APPDATA") or Path.home())
    return Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")


def discover_nexus_logs() -> list[Path]:
    """log.adi of the default Nexus folder ``tempo`` first, then ``tempo-<profile>``."""
    root = nexus_config_root()
    try:
        folders = [p for p in root.iterdir() if p.name == "tempo" or p.name.startswith("tempo-")]
    except OSError:
        return []
    found = []
    for folder in sorted(folders, key=lambda p: (p.name != "tempo", p.name.casefold())):
        candidate = folder / NEXUS_LOG_NAME
        try:
            if candidate.is_file():
                found.append(candidate)
        except OSError:
            continue
    return found


def default_nexus_log() -> Path:
    found = discover_nexus_logs()
    return found[0] if found else nexus_config_root() / "tempo" / NEXUS_LOG_NAME


def is_nexus_client(client_id: Any) -> bool:
    """WSJT-X sender id or ADIF PROGRAMID of Nexus ("Nexus", "Nexus - <window>")."""
    text = str(client_id or "").strip()
    return text == "Nexus" or text.startswith("Nexus - ")


# ---------- reading log.adi ----------
Stamp = tuple[int, int]


def file_stamp(path: Path | None) -> Stamp | None:
    try:
        info = os.stat(path)
    except (OSError, TypeError, ValueError):
        return None
    return info.st_size, info.st_mtime_ns


def read_shared_bytes(path: Path) -> bytes:
    """Read a file that its owner may replace at any moment.

    A normal open() on Windows forbids replacing the file meanwhile; Nexus
    replaces log.adi after every contact, so deletion/renaming stays allowed.
    """
    if sys.platform != "win32":
        with open(path, "rb") as handle:
            return handle.read()
    import ctypes
    import msvcrt
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel32.CreateFileW
    create.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID, wintypes.DWORD,
                       wintypes.DWORD, wintypes.HANDLE)
    create.restype = wintypes.HANDLE
    # GENERIC_READ, share read|write|delete, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL
    handle = create(str(path), 0x80000000, 0x7, None, 3, 0x80, None)
    if handle is None or handle == wintypes.HANDLE(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    descriptor = msvcrt.open_osfhandle(handle, os.O_RDONLY)
    with open(descriptor, "rb") as stream:
        return stream.read()


_EOH_BYTES_RE = re.compile(rb"<EOH\s*>", re.IGNORECASE)
_MIRROR_RE = re.compile(rb"<APP_NEXUS_MIRROR:\d+>(\d+)", re.IGNORECASE)
_ENDS_WITH_EOR_RE = re.compile(rb"<EOR\s*>\s*\Z", re.IGNORECASE)


@dataclass
class NexusLog:
    """One complete state of log.adi."""

    stamp: Stamp
    records: list["NexusRecord"]
    # Changed by another program: Nexus does not update it until it restarts.
    foreign_change: bool = False


@dataclass
class NexusRecord:
    contact: "Contact"
    nexus_id: str
    fingerprint: str
    app_id: str
    time_off: str = ""
    # The complete QSO; dropped again once the record is known.
    qso: dict[str, Any] | None = field(default=None, repr=False)


def read_nexus_log(path: Path, *, now: float, settle_seconds: float = 0.0) -> NexusLog:
    """Read log.adi, or raise NexusNotReady when it is missing, empty or half written."""
    before = file_stamp(path)
    if before is None:
        raise NexusNotReady("missing")
    if before[0] == 0:
        raise NexusNotReady("empty")
    age = now - before[1] / 1e9
    if -5.0 < age < settle_seconds:
        raise NexusNotReady("busy")
    try:
        raw = read_shared_bytes(path)
    except OSError as exc:
        raise NexusNotReady("unreadable") from exc
    if file_stamp(path) != before or len(raw) != before[0]:
        raise NexusNotReady("busy")

    eoh = _EOH_BYTES_RE.search(raw)
    marker = _MIRROR_RE.search(raw, 0, eoh.start()) if eoh else None
    foreign = marker is not None and int(marker.group(1)) != len(raw) - eoh.end()
    if foreign and -5.0 < age < FOREIGN_CHANGE_SECONDS:
        raise NexusNotReady("busy")
    body_empty = eoh is not None and not raw[eoh.end():].strip()
    if not _ENDS_WITH_EOR_RE.search(raw[-64:]) and not (body_empty and marker is not None and not foreign):
        raise NexusNotReady("empty" if body_empty else "incomplete")
    # The mirror header says "byte lengths"; without it the file decides.
    return NexusLog(before, [_nexus_record(fields) for fields in parse_foreign_adif_bytes(raw)], foreign)


def _nexus_record(fields: dict[str, str]) -> NexusRecord:
    qso = adif_fields_to_qso(fields)
    contact = Contact.of(qso)
    fingerprint = contact.fingerprint
    # Fields that only mean something inside Nexus (or belong to another
    # QSODesk record) do not become part of the local QSO.
    extra = {k: v for k, v in qso["adif_extra"].items() if not k.startswith(("APP_NEXUS_", "APP_TEMPO_"))}
    qso["adif_extra"] = extra
    app_id = str(fields.get(APP_ID_FIELD) or "").strip()
    nexus_id = str(fields.get("APP_NEXUS_ID") or "").strip() or f"fp:{fingerprint}"
    return NexusRecord(contact, nexus_id, fingerprint, app_id, str(qso.get("time_off") or ""), qso)


# ---------- matching ----------
def _digits(value: Any) -> str:
    return "".join(ch for ch in str(value or "") if ch.isdigit())


def _mode_pair(mode: Any) -> tuple[str, str]:
    """(mode family, submode); the submode is empty when it is not known."""
    name = str(mode or "").strip().upper()
    if name in ("USB", "LSB", "SSB"):
        return "SSB", ""  # the sideband says nothing about the contact
    if name in ("FT8", "FT4"):
        return "MFSK", name
    return (ADIF_SUBMODE_PARENTS[name], name) if name in ADIF_SUBMODE_PARENTS else (name, "")


# Submodes of MFSK that are modes of their own for Nexus.
_NEXUS_MODES = frozenset({"FT2", "FT4", "FT8", "FST4", "FST4W", "JS8", "JTTY", "Q65"})


def _nexus_mode(mode: str) -> str:
    """The mode as Nexus compares it: FT4 and JS8 differ, USB and LSB do not."""
    family = _mode_pair(mode)[0]
    return family if family in ("SSB", "MFSK") and mode not in _NEXUS_MODES else mode


def _report(value: Any) -> str:
    match = re.fullmatch(r"R?([+-]?)(\d{1,3})", str(value or "").strip().upper())
    if not match:
        return str(value or "").strip().upper()
    return str(-int(match.group(2)) if match.group(1) == "-" else int(match.group(2)))


def base_call(call: str) -> str:
    """The call without /P, DL/ and the like, as Nexus compares stations."""
    parts = [p for p in str(call or "").upper().split("/") if any(c.isdigit() for c in p)]
    return max(parts, key=len) if parts else str(call or "").upper()


SNAPSHOT_FIELDS = (
    "call", "band", "mode", "freq", "qso_date", "time_on", "rst_sent", "rst_rcvd", "station_call",
)


@dataclass(frozen=True)
class Contact:
    """What identifies a contact on both sides."""

    call: str
    band: str
    mode: str
    when: int | None  # seconds since 1970, UTC
    freq: float | None
    reports: tuple[str, str]
    station: str

    @classmethod
    def of(cls, qso: dict[str, Any]) -> "Contact":
        date, time_on = _digits(qso.get("qso_date"))[:8], _digits(qso.get("time_on"))[:6]
        if len(time_on) == 4:
            time_on += "00"
        try:
            when = int(datetime.strptime(date + time_on, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc).timestamp())
        except ValueError:
            when = None
        if len(date) != 8 or len(time_on) != 6:
            when = None
        try:
            freq = float(str(qso.get("freq") or "").replace(",", "."))
        except ValueError:
            freq = None
        band = str(qso.get("band") or "").strip().lower()
        if not band and freq:
            band = str(band_from_mhz(freq) or "").lower()
        return cls(
            call=str(qso.get("call") or "").strip().upper(), band=band,
            mode=str(qso.get("mode") or "").strip().upper(), when=when, freq=freq or None,
            reports=(_report(qso.get("rst_sent")), _report(qso.get("rst_rcvd"))),
            station=str(qso.get("station_call") or "").strip().upper(),
        )

    @property
    def valid(self) -> bool:
        return bool(self.call and self.band and self.mode and self.when is not None)

    @property
    def fingerprint(self) -> str:
        """Same station, band, mode family and second: survives a new APP_NEXUS_ID."""
        return f"{self.call}|{self.band}|{_mode_pair(self.mode)[0]}|{'' if self.when is None else self.when}"

    def same_as(self, other: "Contact") -> bool:
        if self.call != other.call or self.band != other.band or self.when is None or other.when is None:
            return False
        if self.station and other.station and self.station != other.station:
            return False
        (family, sub), (other_family, other_sub) = _mode_pair(self.mode), _mode_pair(other.mode)
        # MFSK without a submode (older Nexus entries) stands for any of them.
        if family != other_family or (sub and other_sub and sub != other_sub):
            return False
        if self.freq and other.freq and abs(self.freq - other.freq) > DEFAULT_FREQUENCY_TOLERANCE_MHZ:
            return False
        # WSJT-X/WS write one contact up to a few minutes apart, and Nexus takes
        # no second contact inside this window either.
        return abs(self.when - other.when) <= NEXUS_DUPLICATE_SECONDS

    def refused_beside(self, other: "Contact") -> bool:
        """Nexus holds ``other`` and would therefore not take this contact."""
        return (
            self.when is not None and other.when is not None and self.band == other.band
            and base_call(self.call) == base_call(other.call)
            and abs(self.when - other.when) <= NEXUS_DUPLICATE_SECONDS
            and _nexus_mode(self.mode) == _nexus_mode(other.mode)
        )

    def rank(self, other: "Contact") -> tuple[int, int] | None:
        """How well both fit together, best first: (tier, seconds apart)."""
        if self.when is None or other.when is None:
            return None
        distance = abs(self.when - other.when)
        if self.same_as(other):
            if distance <= SAME_MOMENT_SECONDS:
                return RANK_SAME_MOMENT, distance
            same_reports = all(self.reports) and self.reports == other.reports
            return (RANK_SAME_REPORTS if same_reports else RANK_NEAR), distance
        return (RANK_REFUSED, distance) if self.refused_beside(other) else None

    def repeats(self, other: "Contact") -> bool:
        """The same contact logged again, not a second one: only with the same reports."""
        if self.fingerprint == other.fingerprint:
            return True
        if not self.same_as(other):
            return False
        # MFSK without a submode beside the same contact with one: an older
        # Nexus entry, whatever its reports are.
        unnamed = {_mode_pair(self.mode), _mode_pair(other.mode)}
        return self.reports == other.reports or (("MFSK", "") in unnamed and len(unnamed) == 2)

    def reports_close(self, other: "Contact") -> bool:
        """Both reports at most 2 dB apart (repeat logs of one digital contact)."""
        try:
            return all(abs(int(a) - int(b)) <= REPEAT_REPORT_DB for a, b in zip(self.reports, other.reports))
        except ValueError:
            return False


SAME_MOMENT_SECONDS = 5
REPEAT_REPORT_DB = 2
RANK_SAME_MOMENT, RANK_SAME_REPORTS, RANK_NEAR, RANK_REFUSED = range(4)


class ContactIndex:
    """Contacts by station and band, with a value for each."""

    def __init__(self) -> None:
        self._by_station: dict[tuple[str, str], list[tuple[Contact, Any]]] = {}

    def add(self, contact: Contact, value: Any = True) -> None:
        self._by_station.setdefault((base_call(contact.call), contact.band), []).append((contact, value))

    def beside(self, contact: Contact) -> list[tuple[Contact, Any]]:
        return self._by_station.get((base_call(contact.call), contact.band), [])


@dataclass(frozen=True)
class Candidate:
    """One side of ``pair_contacts``; a QSO edited after sending has two versions."""

    key: Any
    contacts: tuple[Contact, ...]
    worst_rank: int = RANK_REFUSED


def pair_contacts(local: Iterable[Candidate], nexus: Iterable[Candidate]) -> dict[Any, Any]:
    """{Nexus key: local key}, one to one, best fitting pairs first."""
    index = ContactIndex()
    for candidate in local:
        for contact in candidate.contacts:
            index.add(contact, candidate)
    ranked = []
    for order, candidate in enumerate(nexus):
        for contact in candidate.contacts:
            for other, partner in index.beside(contact):
                rank = contact.rank(other)
                if rank is not None and rank[0] <= min(candidate.worst_rank, partner.worst_rank):
                    ranked.append((rank, order, str(partner.key), candidate.key, partner.key))
    pairs: dict[Any, Any] = {}
    used = set()
    for _rank, _order, _name, nexus_key, local_key in sorted(ranked, key=lambda row: row[:3]):
        if nexus_key not in pairs and local_key not in used:
            pairs[nexus_key] = local_key
            used.add(local_key)
    return pairs


# ---------- records for Nexus ----------
def _clean(value: Any) -> str:
    text = " ".join(str(value or "").split())
    text = "".join(ch for ch in text if ch.isprintable() and ch not in "<>")
    return text.strip()[:NEXUS_MAX_VALUE].strip()


def sendable(contact: Contact, own_call: str) -> bool:
    return (
        contact.valid and contact.when is not None and 946_684_800 <= contact.when < 4_102_444_800
        and _CALL_RE.fullmatch(contact.call) is not None and base_call(contact.call) != base_call(own_call)
    )


def build_datagram(qso: dict[str, Any], own_call: str) -> bytes:
    """One contact as ADIF text with byte lengths, at most 4096 bytes."""
    fields = {name: _clean(value) for name, value in qso_to_adif_fields(qso).items() if name in NEXUS_FIELDS}
    fields["STATION_CALLSIGN"] = own_call
    fields["FREQ"] = fields.get("FREQ", "").replace(",", ".")
    names = [name for name in NEXUS_FIELDS if fields.get(name)]
    while True:
        text = (
            adif_field_utf8("PROGRAMID", "DA6IT QSODesk") + "<EOH>"
            + "".join(adif_field_utf8(name, fields[name]) for name in names) + "<EOR>"
        )
        data = text.encode("utf-8")
        if len(data) <= NEXUS_MAX_DATAGRAM:
            return data
        names.pop()  # the least important field is last


def nexus_import_file(qsos: Iterable[dict[str, Any]], own_call: str) -> bytes:
    """An ADIF file with byte lengths for Nexus' own "Import ADIF"."""
    parts = [
        f"DA6IT QSODesk {VERSION} for Nexus\n", adif_field_utf8("ADIF_VER", "3.1.8"),
        adif_field_utf8("PROGRAMID", "DA6IT QSODesk"), adif_field_utf8("PROGRAMVERSION", VERSION),
        adif_field_utf8(ADIF_BYTE_LENGTHS_FIELD, "BYTES"), "<EOH>\n",
    ]
    for qso in qsos:
        fields = qso_to_adif_fields(qso)
        fields["STATION_CALLSIGN"] = fields.get("STATION_CALLSIGN") or own_call
        for name, value in fields.items():
            text = "" if value is None else str(value).encode("utf-8", "replace").decode("utf-8")
            parts.append(adif_field_utf8(name, text))
        parts.append("<EOR>\n")
    return "".join(parts).encode("utf-8")


# ---------- texts ----------
PROBLEM_TEXTS = {
    "missing": "Nexus-Logbuch nicht gefunden (log.adi)",
    "empty": "Nexus-Logbuch ist noch leer",
    "busy": "Nexus schreibt gerade, nächster Versuch folgt",
    "incomplete": "Nexus-Logbuch ist unvollständig, nächster Versuch folgt",
    "unreadable": "Nexus-Logbuch ist gerade nicht lesbar, nächster Versuch folgt",
    "no_call": "Im Profil fehlt das Stationsrufzeichen",
    "own_file": "Diese Datei ist das Logbuch von QSODesk, bitte log.adi von Nexus wählen",
    "own_port": "Der Nexus-Port ist der UDP-Port von QSODesk, bitte 2239 verwenden",
    "error": "Abgleich nicht möglich, Details in startup.log",
}


def format_nexus_result(data: dict[str, Any], tr: Callable[[str], str]) -> str:
    """The status line of the Nexus card."""
    if not data.get("at"):
        return tr("Noch kein Abgleich mit Nexus.")

    def number(key: str) -> int:
        try:
            return int(data.get(key) or 0)
        except (TypeError, ValueError):
            return 0

    parts = [tr("Zuletzt geprüft: {at}").format(at=data["at"])]
    problem = str(data.get("problem") or "")
    if problem:
        parts.append(tr(PROBLEM_TEXTS.get(problem, PROBLEM_TEXTS["error"])))
    else:
        parts.append(tr("{n} QSOs in Nexus").format(n=number("in_nexus")))
    for key, text in (
        ("imported", "zuletzt übernommen: {n} ({at})"),
        ("sent", "zuletzt gesendet: {n} ({at})"),
    ):
        if number(key):
            parts.append(tr(text).format(n=number(key), at=data.get(key + "_at") or ""))
    if not problem:
        for key, text in (
            ("offer", "{n} QSOs fehlen in Nexus: bitte über „ADIF für Nexus speichern …“ übertragen"),
            ("waiting", "{n} gesendet, noch nicht in Nexus angekommen"),
            ("open", "{n} noch zu senden"),
            ("filed", "{n} in einer ADIF-Datei, noch nicht in Nexus"),
            ("failed", "{n} von Nexus nicht angenommen"),
            ("refused", "{n} von Nexus als doppelt abgelehnt"),
            ("repeats", "{n} Wiederholungen in Nexus übersprungen"),
            ("skipped_station", "{n} mit anderem Stationsrufzeichen übersprungen"),
            ("skipped_own", "{n} mit dem eigenen Rufzeichen als Gegenstation übersprungen"),
            ("invalid", "{n} unvollständige Einträge übersprungen"),
        ):
            if number(key):
                parts.append(tr(text).format(n=number(key)))
        if number("open") and data.get("running") is False:
            parts.append(tr("Nexus läuft nicht oder nimmt keine QSOs an"))
        if data.get("foreign_change"):
            parts.append(tr("log.adi wurde von einem anderen Programm geändert; bitte Nexus neu starten"))
    return " · ".join(parts)
