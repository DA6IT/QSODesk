"""One run of the two-way sync with the Nexus logbook (no Tk).

Nexus -> QSODesk: contacts missing here are taken over from log.adi.
QSODesk -> Nexus: contacts missing there are sent to Nexus' UDP port.  Nexus
never answers, so a contact counts as arrived only once log.adi shows it.

Two tables in the profile database remember what was in both logbooks before.
That is what keeps deleted contacts deleted: a Nexus record seen once is never
imported again, and a local QSO that was in Nexus once is never sent again.
"""
from __future__ import annotations

import json
import socket
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

from feature_nexus_data import (
    SETTING_LAST_RESULT, SNAPSHOT_FIELDS, Contact, ContactIndex, NexusLog, NexusNotReady, NexusRecord,
    NexusSettings, base_call, build_datagram, default_nexus_log, file_stamp, nexus_import_file, read_nexus_log,
    sendable,
)
from local_ports import local_udp_port_used
from logger_core import qso_hash, utc_now_iso
from qso_duplicates import group_repeated_logs, group_representative
from wsjtx_sync import _active_station_call, _normalize_qso

# Nexus takes 30 contacts at once and then 10 per minute from one computer and
# drops the rest without a word; stay well below.
SEND_LIMIT = 5
SEND_WINDOW_SECONDS = 60.0
# More than this many missing contacts go into an ADIF file instead.
MAX_OPEN_FOR_UDP = 25
# Waiting time after each attempt before the contact is sent again.
RETRY_SECONDS = (120.0, 600.0, 3600.0, 6 * 3600.0, 12 * 3600.0)
# Give the live connection (UDP 2237) time to deliver a new Nexus contact.
IMPORT_DELAY_SECONDS = 8.0
SETTLE_SECONDS = 1.5

PRESENT = "present"  # is or was in Nexus: never send again
ORIGIN = "origin"  # came from Nexus: never send
SENT = "sent"
FILED = "filed"  # written to an ADIF file for Nexus' own import
FAILED = "failed"
_NEW_STATE = {"state": "", "snapshot": "", "attempts": 0, "sent_at": 0.0, "next_try": 0.0}


@dataclass
class NexusResult:
    problem: str = ""
    in_nexus: int = 0
    imported: int = 0
    import_waiting: int = 0
    import_deferred: int = 0
    sent: int = 0
    open: int = 0
    waiting: int = 0
    filed: int = 0
    failed: int = 0
    offer: int = 0
    skipped_station: int = 0
    skipped_own: int = 0
    invalid: int = 0
    foreign_change: bool = False
    running: bool | None = None


class NexusMemory:
    """What was seen in Nexus and what happened to each local QSO."""

    def __init__(self, db) -> None:
        self.db = db
        with db.lock:
            db.conn.execute(
                "CREATE TABLE IF NOT EXISTS nexus_seen (nexus_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL,"
                " local_id TEXT NOT NULL DEFAULT '', seen_at TEXT NOT NULL)"
            )
            db.conn.execute(
                "CREATE TABLE IF NOT EXISTS nexus_local (local_id TEXT PRIMARY KEY, state TEXT NOT NULL,"
                " snapshot TEXT NOT NULL DEFAULT '', attempts INTEGER NOT NULL DEFAULT 0,"
                " sent_at REAL NOT NULL DEFAULT 0, next_try REAL NOT NULL DEFAULT 0, updated_at TEXT NOT NULL)"
            )
            db._commit()

    def seen(self) -> tuple[set[str], set[str]]:
        with self.db.lock:
            rows = self.db.conn.execute("SELECT nexus_id, fingerprint FROM nexus_seen").fetchall()
        return {str(r[0]) for r in rows}, {str(r[1]) for r in rows}

    def add_seen(self, records: Iterable[tuple[NexusRecord, str]]) -> None:
        now = utc_now_iso()
        rows = [(record.nexus_id, record.fingerprint, local_id, now) for record, local_id in records]
        if rows:
            with self.db.lock:
                self.db.conn.executemany(
                    "INSERT OR IGNORE INTO nexus_seen(nexus_id,fingerprint,local_id,seen_at) VALUES(?,?,?,?)", rows,
                )
                self.db._commit()

    def states(self) -> dict[str, dict[str, Any]]:
        with self.db.lock:
            rows = self.db.conn.execute(
                "SELECT local_id,state,snapshot,attempts,sent_at,next_try FROM nexus_local"
            ).fetchall()
        return {
            str(r[0]): {"state": str(r[1]), "snapshot": str(r[2]), "attempts": int(r[3]), "sent_at": float(r[4]),
                        "next_try": float(r[5])}
            for r in rows
        }

    def set_states(self, rows: Iterable[tuple[str, str, dict[str, Any] | None, int, float, float]]) -> None:
        now = utc_now_iso()
        values = [
            (local_id, state, snapshot_text(qso) if qso else "", attempts, sent_at, next_try, now)
            for local_id, state, qso, attempts, sent_at, next_try in rows
        ]
        if values:
            with self.db.lock:
                self.db.conn.executemany(
                    "INSERT OR REPLACE INTO nexus_local(local_id,state,snapshot,attempts,sent_at,next_try,updated_at)"
                    " VALUES(?,?,?,?,?,?,?)", values,
                )
                self.db._commit()

    def mark(self, local_ids: Iterable[str], state: str) -> None:
        self.set_states((local_id, state, None, 0, 0.0, 0.0) for local_id in local_ids)

    def deleted_ids(self) -> set[str]:
        """QSOs deleted in the logbook, also before Nexus was switched on."""
        with self.db.lock:
            return {
                str(r[0]) for r in self.db.conn.execute(
                    "SELECT local_id FROM sync_change_journal WHERE operation='delete' "
                    "UNION SELECT local_id FROM sync_meta WHERE status='pending_delete'"
                )
            }


def snapshot_text(qso: dict[str, Any]) -> str:
    return json.dumps({key: str(qso.get(key) or "") for key in SNAPSHOT_FIELDS}, ensure_ascii=False)


def _snapshot_contact(text: str) -> Contact | None:
    try:
        data = json.loads(text) if text else None
    except ValueError:
        return None
    return Contact.of(data) if isinstance(data, dict) else None


def send_datagram(port: int, data: bytes) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.sendto(data, ("127.0.0.1", port))


class NexusEngine:
    """Sync state of one logger profile; ``run`` is called from worker threads only."""

    def __init__(
        self, store, db, *, now: Callable[[], float] = time.time, send: Callable[[int, bytes], None] = send_datagram,
        running: Callable[[int], bool] = local_udp_port_used, settle_seconds: float = SETTLE_SECONDS,
        import_delay: float = IMPORT_DELAY_SECONDS,
    ) -> None:
        self.store, self.db = store, db
        self.now, self.send, self.running = now, send, running
        self.settle_seconds, self.import_delay = settle_seconds, import_delay
        self.cancel = threading.Event()
        self.next_due: float | None = None
        self._lock = threading.Lock()
        self._memory: NexusMemory | None = None
        self._log: NexusLog | None = None
        self._log_path: Path | None = None
        self._done_stamps: tuple | None = None
        self._first_noticed: dict[str, float] = {}
        self._sent_times: deque[float] = deque()
        self._runs = 0

    @property
    def memory(self) -> NexusMemory:
        if self._memory is None:
            self._memory = NexusMemory(self.db)
        return self._memory

    # ---- when to run --------------------------------------------------
    def _stamps(self, settings: NexusSettings) -> tuple:
        path = settings.log_path or default_nexus_log()
        return settings, str(path), file_stamp(path), file_stamp(self.store.canonical_path)

    def needs_run(self, settings: NexusSettings) -> bool:
        """Cheap check for the timer: did a logbook change, or is a contact due?"""
        if self._done_stamps is None or self._stamps(settings) != self._done_stamps:
            return True
        return self.next_due is not None and self.next_due <= self.now() and self.running(settings.port)

    # ---- one run --------------------------------------------------------
    def run(
        self, settings: NexusSettings, *, manual: bool = False, may_import: bool = True,
        hold: Iterable[str] = (), own_udp_port: int | None = None,
    ) -> NexusResult:
        with self._lock:
            stamps = self._stamps(settings)
            try:
                result = self._run(settings, manual, may_import, frozenset(hold), own_udp_port)
            except NexusNotReady as exc:
                result = NexusResult(problem=exc.code)
            # A half written or still unsettled file is looked at again.
            unfinished = result.problem in ("busy", "incomplete", "unreadable")
            unfinished = unfinished or result.import_waiting or result.import_deferred or hold
            self._done_stamps = None if unfinished else stamps
            self._runs += 1
            self._remember(result)
            return result

    def _load_log(self, path: Path) -> NexusLog:
        stamp = file_stamp(path)
        if self._log is None or self._log_path != path or stamp is None or self._log.stamp != stamp:
            self._log = None
            self._log = read_nexus_log(path, now=self.now(), settle_seconds=self.settle_seconds)
            self._log_path = path
        return self._log

    def _run(
        self, settings: NexusSettings, manual: bool, may_import: bool, hold: frozenset[str], own_udp_port: int | None,
    ) -> NexusResult:
        own_call = _active_station_call(self.db)
        if not own_call:
            raise NexusNotReady("no_call")
        path = settings.log_path or default_nexus_log()
        if _same_file(path, self.store.canonical_path):
            raise NexusNotReady("own_file")
        if settings.export_enabled and own_udp_port == settings.port:
            raise NexusNotReady("own_port")
        log = self._load_log(path)
        result = NexusResult(in_nexus=len(log.records), foreign_change=log.foreign_change)

        local = {str(q["local_id"]): q for q in self.store.scan()}
        own_local = {
            local_id: contact for local_id, contact in ((i, Contact.of(q)) for i, q in local.items())
            if contact.station in ("", own_call)
        }
        usable = self._usable_records(log.records, own_call, result)
        states = self.memory.states()

        self._confirm(own_local, usable, states)
        self._import(settings, manual, may_import, own_call, local, own_local, usable, states, result)
        self._export(settings, manual, own_call, local, own_local, states, hold, log, result)
        return result

    def _usable_records(self, records: list[NexusRecord], own_call: str, result: NexusResult) -> list[NexusRecord]:
        usable = []
        for record in records:
            contact = record.contact
            if contact.station and contact.station != own_call:
                result.skipped_station += 1
            elif not contact.valid:
                result.invalid += 1
            elif base_call(contact.call) == base_call(own_call):
                result.skipped_own += 1  # test entries
            else:
                usable.append(record)
        return usable

    def _confirm(self, own_local: dict[str, Contact], usable: list[NexusRecord], states: dict[str, dict]) -> None:
        """Note every local QSO that Nexus has (or would refuse as a duplicate)."""
        open_ids = [i for i in own_local if (states.get(i) or {}).get("state") not in (PRESENT, ORIGIN)]
        if not open_ids:
            return
        index = ContactIndex()
        app_ids = set()
        for record in usable:
            index.add(record.contact)
            app_ids.add(record.app_id)
        present = []
        for local_id in open_ids:
            contact, row = own_local[local_id], states.get(local_id)
            as_sent = _snapshot_contact(row["snapshot"]) if row is not None else None
            if (
                local_id in app_ids or index.find(contact) or index.find(contact, refused=True)
                or (as_sent is not None and index.find(as_sent))
            ):
                present.append(local_id)
        self.memory.mark(present, PRESENT)
        for local_id in present:
            # The snapshot stays for this run: the import must still recognise
            # a QSO that was edited here after it had been sent.
            states[local_id] = {**_NEW_STATE, **states.get(local_id, {}), "state": PRESENT}

    # ---- Nexus -> QSODesk ----------------------------------------------
    def _import(
        self, settings: NexusSettings, manual: bool, may_import: bool, own_call: str, local: dict[str, dict],
        own_local: dict[str, Contact], usable: list[NexusRecord], states: dict[str, dict], result: NexusResult,
    ) -> None:
        seen_ids, seen_prints = self.memory.seen()

        def is_seen(record: NexusRecord) -> bool:
            return record.nexus_id in seen_ids or record.fingerprint in seen_prints

        unseen = [record for record in usable if not is_seen(record)]
        if not unseen:
            self._drop_details(())
            return
        index = ContactIndex()
        for local_id, contact in own_local.items():
            index.add(contact, local_id)
        # Contacts sent to or received from Nexus whose local QSO was changed
        # or deleted before log.adi showed them.
        for local_id, row in states.items():
            contact = _snapshot_contact(row["snapshot"])
            if contact is not None:
                index.add(contact, local_id)
        gone = self.memory.deleted_ids() if any(record.app_id for record in unseen) else set()

        known: list[tuple[NexusRecord, str]] = []
        missing: list[tuple[list[NexusRecord], NexusRecord]] = []
        # Repeated logs of one contact are one contact, as in the WSJT-X sync.
        # The groups are built from every record: a repeat of a seen contact
        # is not a new one.
        for group in self._groups(usable):
            fresh = [record for record in group if not is_seen(record)]
            if not fresh:
                continue
            match = next(
                (hit for hit in (
                    record.app_id if record.app_id in local or record.app_id in gone or record.app_id in states
                    else index.find(record.contact)
                    for record in group
                ) if hit), None,
            )
            if match is not None or len(fresh) < len(group):
                known.extend((record, match or "") for record in fresh)
            else:
                missing.append((group, self._representative(group)))
        self.memory.add_seen(known)

        if not settings.import_enabled:
            self._drop_details(record for group, _first in missing for record in group)
            return
        now = self.now()
        # Nothing to wait for on the first run and when the user asks for it.
        since = now - self.import_delay if manual or self._runs == 0 else now
        self._first_noticed = {
            first.nexus_id: min(since, self._first_noticed.get(first.nexus_id, since)) for _group, first in missing
        }
        ready = [
            (group, first) for group, first in missing
            if now - self._first_noticed[first.nexus_id] >= self.import_delay
        ]
        result.import_deferred = len(missing) - len(ready)
        self._drop_details(record for group, _first in missing for record in group)
        if not ready:
            return
        if not may_import:
            result.import_waiting = len(ready)
            return
        result.imported = self._add_to_store(ready, own_call, local, states)

    @staticmethod
    def _groups(records: list[NexusRecord]) -> list[list[NexusRecord]]:
        rows = []
        for record in records:
            contact = record.contact
            when = datetime.fromtimestamp(contact.when or 0, tz=timezone.utc)
            rows.append({
                "call": contact.call, "band": contact.band, "mode": contact.mode, "freq": contact.freq,
                "qso_date": when.strftime("%Y-%m-%d"), "time_on": when.strftime("%H%M%S"),
                "time_off": record.time_off, "rst_sent": contact.reports[0], "rst_rcvd": contact.reports[1],
                "_record": record,
            })
        return [[row["_record"] for row in group] for group in group_repeated_logs(rows)]

    @staticmethod
    def _representative(group: list[NexusRecord]) -> NexusRecord:
        rows = [
            {"rst_sent": record.contact.reports[0], "rst_rcvd": record.contact.reports[1], "_record": record}
            for record in group
        ]
        return group_representative(rows)["_record"]

    def _drop_details(self, keep: Iterable[NexusRecord]) -> None:
        """Keep complete QSOs in memory only for records that are still missing."""
        if self._log is None:
            return
        wanted = {id(record) for record in keep}
        for record in self._log.records:
            if id(record) not in wanted:
                record.qso = None

    def _add_to_store(
        self, ready: list[tuple[list[NexusRecord], NexusRecord]], own_call: str, local: dict[str, dict],
        states: dict[str, dict],
    ) -> int:
        if any(first.qso is None for _group, first in ready):
            self._log = None  # read the file again on the next run
            raise NexusNotReady("busy")
        with self.store.lock:
            # A QSO may have been saved while log.adi was compared.
            index = ContactIndex()
            for qso in self.store.scan():
                if str(qso["local_id"]) not in local and str(qso.get("station_call") or "").upper() in ("", own_call):
                    index.add(Contact.of(qso), str(qso["local_id"]))
            rows, new, known = [], [], []
            for group, first in ready:
                match = index.find(first.contact)
                if match is not None:
                    known.extend((record, match) for record in group)
                    continue
                row = _normalize_qso(dict(first.qso or {}), self.db)
                row["local_id"] = str(uuid.uuid4())
                rows.append(row)
                new.extend((record, row["local_id"]) for record in group)
                index.add(first.contact, row["local_id"])
            saved = self.store.add_many(rows)
        with self.db.bulk():
            for row in saved:
                self.db.ensure_local(row["local_id"], qso_hash(row))
            self.memory.mark([row["local_id"] for row in saved], PRESENT)
            self.memory.add_seen(known + new)
        for row in saved:
            states[row["local_id"]] = {**_NEW_STATE, "state": PRESENT}
        return len(saved)

    # ---- QSODesk -> Nexus ----------------------------------------------
    @staticmethod
    def _missing_in_nexus(own_call: str, own_local: dict[str, Contact], states: dict[str, dict]) -> list[str]:
        ids = [
            local_id for local_id, contact in own_local.items()
            if (states.get(local_id) or {}).get("state") not in (PRESENT, ORIGIN) and sendable(contact, own_call)
        ]
        ids.sort(key=lambda i: (own_local[i].when or 0, i))
        return ids

    def _export(
        self, settings: NexusSettings, manual: bool, own_call: str, local: dict[str, dict],
        own_local: dict[str, Contact], states: dict[str, dict], hold: frozenset[str], log: NexusLog,
        result: NexusResult,
    ) -> None:
        self.next_due = None
        if not settings.export_enabled:
            return
        now = self.now()
        fresh, sent, filed, failed = [], [], [], []
        for local_id in self._missing_in_nexus(own_call, own_local, states):
            row = states.get(local_id)
            state = row["state"] if row else ""
            if state == SENT and row["attempts"] >= len(RETRY_SECONDS) and row["next_try"] <= now:
                state = FAILED
                self.memory.set_states([(local_id, FAILED, local[local_id], row["attempts"], row["sent_at"], 0.0)])
            {"": fresh, SENT: sent, FILED: filed, FAILED: failed}.get(state, fresh).append(local_id)
        if manual and len(fresh) + len(sent) + len(filed) + len(failed) <= MAX_OPEN_FOR_UDP:
            # The user asked for it: try the given-up ones again, too.
            fresh, filed, failed = fresh + filed + failed, [], []
        result.filed, result.failed = len(filed), len(failed)
        if len(fresh) + len(sent) > MAX_OPEN_FOR_UDP:
            result.offer = len(fresh) + len(sent)
            return

        due = [i for i in fresh if i not in hold]
        for local_id in sent:
            row = states[local_id]
            wait_until = row["sent_at"] + RETRY_SECONDS[0] if manual else row["next_try"]
            if wait_until > now:
                continue
            as_sent = _snapshot_contact(row["snapshot"])
            if as_sent is not None and not as_sent.same_as(own_local[local_id]) \
                    and log.stamp[1] / 1e9 <= row["sent_at"] + 10:
                continue  # edited meanwhile, and Nexus has not shown yet whether it took the first version
            due.append(local_id)
        result.waiting = len(sent)
        result.open = len(fresh)
        if due:
            result.running = self.running(settings.port)
        if due and result.running:
            for local_id in due:
                if self.cancel.is_set() or not self._may_send(now):
                    break
                attempts = 1 if local_id in fresh else states[local_id]["attempts"] + 1
                next_try = now + RETRY_SECONDS[min(attempts, len(RETRY_SECONDS)) - 1]
                qso = local[local_id]
                # Noted first: a crash in between must not lead to a second QSO.
                self.memory.set_states([(local_id, SENT, qso, attempts, now, next_try)])
                states[local_id] = {"state": SENT, "snapshot": snapshot_text(qso), "attempts": attempts,
                                    "sent_at": now, "next_try": next_try}
                try:
                    self.send(settings.port, build_datagram(qso, own_call))
                except OSError:
                    break
                self._sent_times.append(now)
                result.sent += 1
                if local_id in fresh:
                    result.open -= 1
                    result.waiting += 1
        still_open = [i for i in fresh if (states.get(i) or {}).get("state") != SENT]
        times = [states[i]["next_try"] for i in fresh + sent if (states.get(i) or {}).get("state") == SENT]
        if still_open:
            free_at = self._sent_times[0] + SEND_WINDOW_SECONDS if len(self._sent_times) >= SEND_LIMIT else now + 5
            times.append(free_at)
        self.next_due = min(times) if times else None

    def _may_send(self, now: float) -> bool:
        while self._sent_times and not 0 <= now - self._sent_times[0] < SEND_WINDOW_SECONDS:
            self._sent_times.popleft()
        return len(self._sent_times) < SEND_LIMIT

    # ---- ADIF file for Nexus' own import -------------------------------
    def save_import_file(self, settings: NexusSettings, target: Path, *, everything: bool = False) -> int:
        """Write the contacts missing in Nexus (or all) for its "Import ADIF"."""
        target = Path(target)
        log_path = settings.log_path or default_nexus_log()
        if (
            _same_file(target, log_path) or _same_file(target, self.store.canonical_path)
            or (target.name.lower() in ("log.adi", "log.sqlite3") and target.parent.name.lower().startswith("tempo"))
        ):
            raise ValueError("Bitte eine neue Datei wählen, nicht das Logbuch selbst.")
        with self._lock:
            own_call = _active_station_call(self.db)
            local = {str(q["local_id"]): q for q in self.store.scan()}
            own_local = {
                i: c for i, c in ((i, Contact.of(q)) for i, q in local.items()) if c.station in ("", own_call)
            }
            states = {} if everything else self.memory.states()
            ids = self._missing_in_nexus(own_call, own_local, states)
            if not ids:
                return 0
            temporary = target.with_name(target.name + ".part")
            temporary.write_bytes(nexus_import_file((local[i] for i in ids), own_call))
            temporary.replace(target)
            if not everything:
                self.memory.set_states([(i, FILED, local[i], 0, self.now(), 0.0) for i in ids])
            self._done_stamps = None
            return len(ids)

    # ---- live QSOs from Nexus (UDP 2237) -------------------------------
    def note_from_nexus(self, qso: dict[str, Any]) -> None:
        """The QSO with this local_id came from Nexus: never send it back."""
        self.memory.set_states([(str(qso["local_id"]), ORIGIN, qso, 0, 0.0, 0.0)])

    # ---- status line ----------------------------------------------------
    def last_result(self) -> dict[str, Any]:
        try:
            data = json.loads(self.db.get_setting(SETTING_LAST_RESULT, "") or "{}")
        except ValueError:
            return {}
        return data if isinstance(data, dict) else {}

    def _remember(self, result: NexusResult) -> None:
        stamp = datetime.fromtimestamp(self.now()).strftime("%d.%m.%Y %H:%M")
        data = self.last_result()
        for key in ("imported", "sent"):
            if getattr(result, key):
                data[key], data[key + "_at"] = getattr(result, key), stamp
        for key, value in vars(result).items():
            if key not in ("imported", "sent", "import_waiting", "import_deferred"):
                data[key] = value
        data["at"] = stamp
        self.db.set_setting(SETTING_LAST_RESULT, json.dumps(data, ensure_ascii=False))


def _same_file(left: Path, right: Path) -> bool:
    try:
        return Path(left).resolve() == Path(right).resolve()
    except OSError:
        return str(left) == str(right)
