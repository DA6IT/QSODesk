"""One run of the two-way sync with the Nexus logbook (no Tk).

Nexus -> QSODesk: contacts missing here are taken over from log.adi.
QSODesk -> Nexus: contacts missing there are sent to Nexus' UDP port.  Nexus
never answers, so a contact counts as arrived only once log.adi shows it.

Two tables in the profile database remember what was in both logbooks before.
That is what keeps deleted contacts deleted: a Nexus record seen once is never
imported again, and a local QSO that was in Nexus once is never sent again.

Both logbooks are matched one to one.  A Nexus record left over is a second
contact with the same station and imported, unless its reports show that it is
the same contact logged again.
"""
from __future__ import annotations

import json
import socket
import threading
import time
import uuid
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

from feature_nexus_data import (
    RANK_REFUSED, RANK_SAME_REPORTS, SETTING_LAST_RESULT, SNAPSHOT_FIELDS, Candidate, Contact, ContactIndex,
    NexusLog, NexusNotReady, NexusRecord, NexusSettings, base_call, build_datagram, default_nexus_log, file_stamp,
    nexus_import_file, pair_contacts, read_nexus_log, sendable,
)
from local_ports import local_udp_port_used
from logger_core import qso_hash, refuse_log_folder, utc_now_iso
from qso_duplicates import group_repeated_logs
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
REFUSED = "refused"  # Nexus has another contact with this station within 300 s: never send
_SETTLED = (PRESENT, ORIGIN, REFUSED)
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
    refused: int = 0
    repeats: int = 0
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

    @contextmanager
    def atomic(self):
        """All or nothing, also when the program ends in between."""
        with self.db.bulk():
            self.db.conn.execute("SAVEPOINT nexus")
            try:
                yield
            except BaseException:
                self.db.conn.execute("ROLLBACK TO nexus")
                raise
            finally:
                self.db.conn.execute("RELEASE nexus")

    def seen(self) -> tuple[dict[str, str], dict[str, str]]:
        """Local QSO of each Nexus record by id and by fingerprint; "" for a repeated log."""
        with self.db.lock:
            rows = self.db.conn.execute(
                "SELECT nexus_id, fingerprint, local_id FROM nexus_seen ORDER BY local_id"
            ).fetchall()
        return {str(r[0]): str(r[2]) for r in rows}, {str(r[1]): str(r[2]) for r in rows}

    def add_seen(self, records: Iterable[tuple[NexusRecord, str]]) -> None:
        now = utc_now_iso()
        rows = [(record.nexus_id, record.fingerprint, local_id, now) for record, local_id in records]
        if rows:
            with self.db.lock:
                self.db.conn.executemany(
                    "INSERT INTO nexus_seen(nexus_id,fingerprint,local_id,seen_at) VALUES(?,?,?,?)"
                    " ON CONFLICT(nexus_id) DO UPDATE SET local_id=excluded.local_id", rows,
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
        self._usable: list[NexusRecord] = []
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
        usable = self._usable = self._usable_records(log.records, own_call, result)
        states = self.memory.states()

        links, missing, repeats = self._match(local, own_local, usable, states)
        self._import(settings, manual, may_import, own_call, local, links, missing, repeats, states, result)
        result.refused = sum((states.get(i) or {}).get("state") == REFUSED for i in own_local)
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

    def _match(
        self, local: dict[str, dict], own_local: dict[str, Contact], usable: list[NexusRecord],
        states: dict[str, dict],
    ) -> tuple[dict[int, str], list[int], dict[int, int]]:
        """Pair both logbooks and remember what is new.

        Returns by position in ``usable``: the local QSO of each known record
        ("" for a repeated log), the records missing here, and the records that
        only repeat another one.
        """
        by_id, by_print = self.memory.seen()
        links: dict[int, str] = {}
        news: dict[int, str] = {}
        for index, record in enumerate(usable):
            linked = by_id.get(record.nexus_id)
            if linked is None:
                linked = by_print.get(record.fingerprint)
                if linked is not None:
                    news[index] = linked  # known contact with a new id
            if linked is not None:
                links[index] = linked
        taken = {local_id for local_id in links.values() if local_id}

        # QSOs without a partner.  What was in Nexus before has one that is
        # gone now; only the very same contact may take its place.
        versions: dict[str, list[Contact]] = {i: [c] for i, c in own_local.items() if i not in taken}
        for local_id, row in states.items():
            as_sent = _snapshot_contact(row["snapshot"])
            if as_sent is not None and local_id not in taken:
                versions.setdefault(local_id, []).append(as_sent)
        fresh = [index for index in range(len(usable)) if index not in links]
        pairs = self._pair_by_app_id(usable, fresh, local, own_local, versions, states)
        paired = set(pairs.values())
        # A known record whose QSO is no longer here: the QSO may have come
        # back with a new id (from Wavelog, for example).
        orphans = [index for index, local_id in links.items() if local_id not in local]
        pairs.update(pair_contacts(
            [
                Candidate(i, tuple(c), RANK_SAME_REPORTS if (states.get(i) or {}).get("state") == PRESENT
                          else RANK_REFUSED)
                for i, c in versions.items() if i not in paired
            ],
            [Candidate(i, (usable[i].contact,)) for i in fresh if i not in pairs]
            + [Candidate(i, (usable[i].contact,), RANK_SAME_REPORTS) for i in orphans],
        ))
        news.update(pairs)
        links.update(pairs)

        missing, repeats = self._missing_and_repeats(usable, links, own_local)
        news.update({index: "" for index, other in repeats.items() if other in links})
        self._remember_match(own_local, usable, states, set(links.values()), news)
        return links, missing, repeats

    def _pair_by_app_id(
        self, usable: list[NexusRecord], fresh: list[int], local: dict[str, dict], own_local: dict[str, Contact],
        versions: dict[str, list[Contact]], states: dict[str, dict],
    ) -> dict[int, str]:
        """Records that name the QSODesk QSO they were made from."""
        named = [index for index in fresh if usable[index].app_id]
        if not named:
            return {}
        gone = self.memory.deleted_ids()
        pairs: dict[int, str] = {}
        best: dict[str, tuple[int, int]] = {}
        for index in named:
            local_id = usable[index].app_id
            if local_id not in own_local:
                if local_id in local or local_id in gone or local_id in states:
                    pairs[index] = local_id  # deleted here, or now of another station
            elif local_id in versions:
                distance = abs((usable[index].contact.when or 0) - (own_local[local_id].when or 0))
                best[local_id] = min(best.get(local_id, (distance, index)), (distance, index))
        pairs.update({index: local_id for local_id, (_distance, index) in best.items()})
        return pairs

    @staticmethod
    def _missing_and_repeats(
        usable: list[NexusRecord], links: dict[int, str], own_local: dict[str, Contact],
    ) -> tuple[list[int], dict[int, int]]:
        """Records without a QSO here: second contacts, and {repeated log: the record it repeats}."""
        rest = sorted((i for i in range(len(usable)) if i not in links), key=lambda i: (usable[i].contact.when, i))
        if not rest:
            return [], {}
        kept = ContactIndex()
        for index, local_id in links.items():
            if local_id:
                contact = usable[index].contact
                if contact.mode == "MFSK" and local_id in own_local:
                    # An older entry without a submode: the QSO here names it.
                    contact = replace(contact, mode=own_local[local_id].mode)
                kept.add(contact, index)
        rows = []
        for index, record in enumerate(usable):
            contact = record.contact
            when = datetime.fromtimestamp(contact.when or 0, tz=timezone.utc)
            rows.append({
                "call": contact.call, "band": contact.band, "mode": contact.mode, "freq": contact.freq,
                "qso_date": when.strftime("%Y-%m-%d"), "time_on": when.strftime("%H%M%S"),
                "time_off": record.time_off, "_index": index,
            })
        group_of = {
            row["_index"]: number for number, group in enumerate(group_repeated_logs(rows)) for row in group
        }
        missing, repeats = [], {}
        for index in rest:
            contact = usable[index].contact
            other = next((
                value for near, value in kept.beside(contact)
                if contact.repeats(near) or (group_of[value] == group_of[index] and contact.reports_close(near))
            ), None)
            if other is None:
                missing.append(index)
                kept.add(contact, index)
            else:
                repeats[index] = other
        return missing, repeats

    def _remember_match(
        self, own_local: dict[str, Contact], usable: list[NexusRecord], states: dict[str, dict],
        linked: set[str], news: dict[int, str],
    ) -> None:
        """Note which QSOs Nexus has, and which it would refuse as duplicates."""
        in_nexus = ContactIndex()
        for record in usable:
            in_nexus.add(record.contact)
        present, refused, reopened = [], [], []
        for local_id, contact in own_local.items():
            row = states.get(local_id) or _NEW_STATE
            if row["state"] in (PRESENT, ORIGIN):
                continue
            if local_id in linked:
                present.append(local_id)
            elif any(contact.refused_beside(other) for other, _value in in_nexus.beside(contact)):
                if row["state"] != REFUSED:
                    refused.append(local_id)
            elif row["state"] == REFUSED and _snapshot_contact(row["snapshot"]) != contact:
                reopened.append(local_id)  # edited since: another time or band
        if not (present or refused or reopened or news):
            return
        with self.memory.atomic():
            self.memory.mark(present, PRESENT)
            self.memory.set_states((i, REFUSED, self.store.find(i), 0, 0.0, 0.0) for i in refused)
            self.memory.mark(reopened, "")
            self.memory.add_seen((usable[index], local_id) for index, local_id in news.items())
        for state, ids in ((PRESENT, present), (REFUSED, refused), ("", reopened)):
            for local_id in ids:
                states[local_id] = {**_NEW_STATE, "state": state}

    # ---- Nexus -> QSODesk ----------------------------------------------
    def _import(
        self, settings: NexusSettings, manual: bool, may_import: bool, own_call: str, local: dict[str, dict],
        links: dict[int, str], missing: list[int], repeats: dict[int, int], states: dict[str, dict],
        result: NexusResult,
    ) -> None:
        usable = self._usable
        result.repeats = len(repeats) + sum(not local_id for local_id in links.values())
        self._drop_details(usable[index] for index in missing)
        if not missing or not settings.import_enabled:
            return
        now = self.now()
        # Nothing to wait for on the first run and when the user asks for it.
        since = now - self.import_delay if manual or self._runs == 0 else now
        ids = [usable[index].nexus_id for index in missing]
        self._first_noticed = {i: min(since, self._first_noticed.get(i, since)) for i in ids}
        ready = [
            index for index in missing
            if now - self._first_noticed[usable[index].nexus_id] >= self.import_delay
        ]
        result.import_deferred = len(missing) - len(ready)
        if not ready:
            return
        if not may_import:
            result.import_waiting = len(ready)
            return
        repeated = [usable[index] for index, other in repeats.items() if other in set(ready)]
        result.imported = self._add_to_store([usable[index] for index in ready], repeated, own_call, local, states)

    def _drop_details(self, keep: Iterable[NexusRecord]) -> None:
        """Keep complete QSOs in memory only for records that are still missing."""
        if self._log is None:
            return
        wanted = {id(record) for record in keep}
        for record in self._log.records:
            if id(record) not in wanted:
                record.qso = None

    def _add_to_store(
        self, ready: list[NexusRecord], repeated: list[NexusRecord], own_call: str, local: dict[str, dict],
        states: dict[str, dict],
    ) -> int:
        if any(record.qso is None for record in ready):
            self._log = None  # read the file again on the next run
            raise NexusNotReady("busy")
        with self.store.lock:
            # A QSO may have been saved while log.adi was compared.
            late = [
                Candidate(str(q["local_id"]), (Contact.of(q),)) for q in self.store.scan()
                if str(q["local_id"]) not in local and str(q.get("station_call") or "").upper() in ("", own_call)
            ]
            known = pair_contacts(late, [Candidate(i, (record.contact,)) for i, record in enumerate(ready)])
            rows, links = [], []
            for index, record in enumerate(ready):
                local_id = known.get(index)
                if local_id is None:
                    row = _normalize_qso(dict(record.qso or {}), self.db)
                    local_id = row["local_id"] = str(uuid.uuid4())
                    rows.append(row)
                links.append((record, local_id))
            saved = self.store.add_many(rows)
        with self.memory.atomic():
            for row in saved:
                self.db.ensure_local(row["local_id"], qso_hash(row))
            self.memory.mark([row["local_id"] for row in saved], PRESENT)
            self.memory.add_seen(links + [(record, "") for record in repeated])
        for row in saved:
            states[row["local_id"]] = {**_NEW_STATE, "state": PRESENT}
        return len(saved)

    # ---- QSODesk -> Nexus ----------------------------------------------
    @staticmethod
    def _missing_in_nexus(own_call: str, own_local: dict[str, Contact], states: dict[str, dict]) -> list[str]:
        ids = [
            local_id for local_id, contact in own_local.items()
            if (states.get(local_id) or {}).get("state") not in _SETTLED and sendable(contact, own_call)
        ]
        ids.sort(key=lambda i: (own_local[i].when or 0, i))
        return ids

    def _export(
        self, settings: NexusSettings, manual: bool, own_call: str, local: dict[str, dict],
        own_local: dict[str, Contact], states: dict[str, dict], hold: frozenset[str], log: NexusLog,
        result: NexusResult,
    ) -> None:
        self.next_due = None
        if not settings.export_enabled or log.foreign_change:
            return  # a log.adi Nexus no longer updates cannot show what arrives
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
                qso = self.store.find(local_id)
                if qso is None:
                    continue  # deleted while this run was going on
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
    def _not_in_nexus(self, own_call: str, everything: bool) -> tuple[dict[str, dict], list[str]]:
        local = {str(q["local_id"]): q for q in self.store.scan()}
        own_local = {i: c for i, c in ((i, Contact.of(q)) for i, q in local.items()) if c.station in ("", own_call)}
        return local, self._missing_in_nexus(own_call, own_local, {} if everything else self.memory.states())

    def count_for_file(self, *, everything: bool = False) -> int:
        """How many QSOs ``save_import_file`` would write now."""
        return len(self._not_in_nexus(_active_station_call(self.db), everything)[1])

    def save_import_file(self, settings: NexusSettings, target: Path, *, everything: bool = False) -> int:
        """Write the contacts missing in Nexus (or all) for its "Import ADIF"."""
        target = Path(target)
        log_path = settings.log_path or default_nexus_log()
        if (
            _same_file(target, log_path) or _same_file(target, self.store.canonical_path)
            or (target.name.lower() in ("log.adi", "log.sqlite3") and target.parent.name.lower().startswith("tempo"))
        ):
            raise ValueError("Bitte eine neue Datei wählen, nicht das Logbuch selbst.")
        refuse_log_folder(target, [self.store.log_dir])
        with self._lock:
            own_call = _active_station_call(self.db)
            local, ids = self._not_in_nexus(own_call, everything)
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
