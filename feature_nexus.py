"""Two-way sync with the Nexus logbook: settings card, timer, manual run.

The rules live in ``feature_nexus_engine.py``.  Everything that reads a file or
sends runs in a worker thread.  While the feature is off there is no timer,
no thread and no socket.
"""
from __future__ import annotations

import threading
import time
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, ttk

from app_common import write_startup_log
from feature_nexus_data import (
    NEXUS_DEFAULT_PORT, NexusSettings, default_nexus_log, format_nexus_result, is_nexus_client, load_nexus_settings,
    parse_port, save_nexus_settings,
)
from feature_nexus_engine import NexusEngine, NexusResult
from logger_core import refuse_log_folder

NEXUS_STARTUP_MS = 5_000
NEXUS_TICK_MS = 30_000
NEXUS_SAVED_MS = 2_000  # after a QSO was saved here
NEXUS_CONFIRM_MS = 8_000  # Nexus rewrites log.adi within 5 seconds
NEXUS_SOON_MS = 3_000


NOTHING_TO_SAVE_TEXT = "Es gibt keine QSOs, die in Nexus fehlen könnten. Es wurde keine Datei gespeichert."


class NexusFeatureMixin:
    def _init_nexus_feature(self) -> None:
        self._nexus_settings = NexusSettings()
        self._nexus_engine: NexusEngine | None = None
        self._nexus_job = None
        self._nexus_job_at = 0.0
        self._nexus_generation = 0
        self._nexus_running = False
        self._nexus_manual_wanted = False
        self._nexus_logged = ""

    # ---- settings -------------------------------------------------------
    def _build_nexus_settings(self, tab) -> None:
        self.nexus_panel = NexusSettingsPanel(
            tab, tr=self._tr, sync_callback=self._nexus_save_and_sync, save_callback=self.save_nexus_adif,
        )
        self.nexus_panel.grid(row=0, column=0, columnspan=2, sticky="nsew")

    def _nexus_load_settings_to_ui(self) -> None:
        self._nexus_settings = load_nexus_settings(self.db)
        if hasattr(self, "nexus_panel"):
            self.nexus_panel.load(self._nexus_settings)
            self._nexus_show_result()

    def _nexus_apply_settings(self) -> None:
        """Settings were saved: start, keep or stop the background check."""
        self._nexus_stop()
        self._nexus_settings = load_nexus_settings(self.db)
        self.nexus_panel.load(self._nexus_settings)
        self._nexus_show_result()
        self._nexus_schedule(NEXUS_SOON_MS)

    def configure_nexus_sync(self) -> None:
        self._show_interface("settings_nexus_tab")

    def _nexus_save_and_sync(self) -> None:
        try:
            self.nexus_panel.save_to_db(self.db)
        except ValueError as exc:
            messagebox.showerror("Nexus", self._tr(str(exc)), parent=self)
            return
        self._nexus_apply_settings()
        self.sync_nexus_now()

    # ---- timer ------------------------------------------------------------
    def _nexus_startup(self) -> None:
        self._nexus_settings = load_nexus_settings(self.db)
        self._nexus_schedule(0)

    def _nexus_schedule(self, delay_ms: int) -> None:
        """Run after ``delay_ms`` unless an earlier run is planned already."""
        if not self._nexus_settings.enabled or self.closing or self.close_requested:
            return
        due = time.monotonic() + delay_ms / 1000
        if self._nexus_job is not None:
            if self._nexus_job_at <= due:
                return
            self._nexus_cancel_job()
        self._nexus_job_at = due
        self._nexus_job = self.after(max(1, int(delay_ms)), self._nexus_tick)

    def _nexus_cancel_job(self) -> None:
        if self._nexus_job is not None:
            try:
                self.after_cancel(self._nexus_job)
            except Exception:
                pass
            self._nexus_job = None

    def _nexus_tick(self) -> None:
        self._nexus_job = None
        if self._nexus_settings.enabled and not self._nexus_start_run():
            self._nexus_schedule(NEXUS_SOON_MS)

    def _nexus_stop(self) -> None:
        """End timer and worker of the current profile (settings, profile switch, exit)."""
        self._nexus_cancel_job()
        self._nexus_generation += 1
        self._nexus_manual_wanted = False
        if self._nexus_engine is not None:
            self._nexus_engine.cancel.set()
            self._nexus_engine = None

    # ---- runs --------------------------------------------------------------
    def sync_nexus_now(self) -> None:
        """Button on the Nexus card and on "Logbuch & Sync"."""
        if not self._nexus_settings.enabled:
            self.configure_nexus_sync()
            hint = self._tr("Bitte zuerst „Mit Nexus abgleichen“ einschalten.")
            self.status_var.set(hint)
            self.nexus_panel.show_status(hint)
            return
        if self._nexus_running:
            self._nexus_manual_wanted = True  # follows right after the background check
        elif not self._nexus_start_run(manual=True, may_import=True):
            self._nexus_manual_wanted = True
            self._nexus_schedule(NEXUS_SOON_MS)
        self._nexus_status(self._tr("Nexus-Logbuch wird abgeglichen …"))

    def _nexus_start_run(self, *, manual: bool = False, may_import: bool = False) -> bool:
        """Start a worker; False when it has to wait.

        Only a run that may add QSOs to the logbook claims ``sync_busy``: it
        must not overlap with a Wavelog or WSJT-X sync.
        """
        if self.closing or self.close_requested or self._nexus_running:
            return False
        if self._nexus_manual_wanted:
            manual = may_import = True
        if may_import and (self.sync_busy or getattr(self, "_qso_write_running", False)):
            return False
        if self._nexus_engine is None:
            self._nexus_engine = NexusEngine(self.store, self.db)
        engine, settings, generation = self._nexus_engine, self._nexus_settings, self._nexus_generation
        profile_id = self.active_profile_id
        hold = {local_id for owner, local_id in self.external_enrichment_pending if owner == profile_id}
        own_port = None
        if self.udp_log_receiver.running:
            own_port = parse_port(self.db.get_setting("udp_log_port", "2237"))
        self._nexus_running = True
        self._nexus_manual_wanted = False
        if may_import:
            self.sync_busy = True
            self.sync_is_automatic = not manual
            self.sync_operation = "nexus"
            self.sync_reason = "manual" if manual else "automatic"

        def worker():
            result, error = None, ""
            try:
                if may_import:
                    self._wait_profile_index()
                if manual or may_import or hold or engine.needs_run(settings):
                    result = engine.run(
                        settings, manual=manual, may_import=may_import, hold=hold, own_udp_port=own_port,
                    )
            except Exception as exc:
                error = repr(exc)
            try:
                self.after(0, lambda: self._nexus_run_done(generation, result, error, manual, may_import))
            except (RuntimeError, tk.TclError):
                # The window is gone: nobody calls back any more.
                self._nexus_running = False
                if may_import:
                    self.sync_busy = False

        threading.Thread(target=worker, name="nexus-sync", daemon=True).start()
        return True

    def _nexus_run_done(
        self, generation: int, result: NexusResult | None, error: str, manual: bool, held_sync: bool,
    ) -> None:
        self._nexus_running = False
        if held_sync:
            self.sync_busy = False
            self.sync_is_automatic = False
            self.sync_operation = self.sync_reason = ""
        if self.closing:
            return
        delay: int | None = NEXUS_TICK_MS
        try:
            delay = self._nexus_finish_run(generation, result, error, manual, held_sync)
        except Exception as exc:
            # Whatever fails in the window: the next check must take place.
            write_startup_log("Nexus-Abgleich, Anzeige: " + repr(exc))
        finally:
            if delay is not None:
                self._nexus_schedule(delay)

    def _nexus_finish_run(
        self, generation: int, result: NexusResult | None, error: str, manual: bool, held_sync: bool,
    ) -> int | None:
        """Show the result; returns when to check again (None: not from here)."""
        if held_sync and self.close_requested:
            self._begin_close_sequence()
            return None
        if result is not None and result.imported:
            self.refresh_qsos()
            self.refresh_stats()
            self._local_sync_change()
        if generation != self._nexus_generation:
            # Profile or settings changed meanwhile; their own timer runs.
            return 0 if self._nexus_manual_wanted else None
        if error:
            result = NexusResult(problem="error")
        if result is None:
            return NEXUS_TICK_MS
        self._nexus_log_result(result, error)
        self._nexus_show_result(failed=bool(error))
        if manual or result.imported or result.sent:
            self._nexus_status(self._nexus_short_text(result))
        return self._nexus_next_delay(result)

    def _nexus_next_delay(self, result: NexusResult) -> int:
        if self._nexus_manual_wanted:
            return 0
        if result.import_waiting:
            return NEXUS_TICK_MS if self._nexus_start_run(may_import=True) else NEXUS_SOON_MS
        if result.problem in ("busy", "incomplete", "unreadable"):
            return NEXUS_SOON_MS
        if result.sent or result.import_deferred:
            return NEXUS_CONFIRM_MS
        return NEXUS_TICK_MS

    def _nexus_log_result(self, result: NexusResult, error: str) -> None:
        """startup.log: only what changed, never one line per check."""
        if result.imported or result.sent:
            write_startup_log(f"Nexus: {result.imported} QSO(s) übernommen, {result.sent} gesendet")
        if result.problem == "busy":
            return
        line = error or result.problem or "ok"
        if line != self._nexus_logged and not (line == "ok" and not self._nexus_logged):
            write_startup_log("Nexus-Abgleich: " + line)
        self._nexus_logged = line

    # ---- texts ---------------------------------------------------------------
    def _nexus_status(self, text: str) -> None:
        self.status_var.set(text)
        if hasattr(self, "sync_label"):
            self.sync_label.configure(text=text)

    def _nexus_short_text(self, result: NexusResult) -> str:
        if result.problem:
            return "Nexus: " + format_nexus_result({"at": "x", "problem": result.problem}, self._tr).split(" · ", 1)[1]
        return self._tr("Nexus: {imported} übernommen · {sent} gesendet").format(
            imported=result.imported, sent=result.sent,
        )

    def _nexus_show_result(self, *, failed: bool = False) -> None:
        if not hasattr(self, "nexus_panel"):
            return
        engine = self._nexus_engine or NexusEngine(self.store, self.db)
        data = engine.last_result()
        if failed:
            data = {"at": time.strftime("%d.%m.%Y %H:%M"), "problem": "error"}
        self.nexus_panel.show_status(format_nexus_result(data, self._tr))

    # ---- hooks of other features -------------------------------------------
    def _nexus_qso_saved(self) -> None:
        """A QSO was saved (form, fast log, contest, UDP): do not wait for the next check."""
        self._nexus_schedule(NEXUS_SAVED_MS)

    def _nexus_note_udp_qso(self, client_id: str, qso: dict) -> None:
        """A received QSO is in the logbook: one from Nexus must not go back there."""
        if not self._nexus_settings.enabled or not is_nexus_client(client_id):
            return
        try:
            if self._nexus_engine is None:
                self._nexus_engine = NexusEngine(self.store, self.db)
            self._nexus_engine.note_from_nexus(qso)
        except Exception as exc:
            # The QSO itself is saved; Nexus recognises duplicates on its own.
            write_startup_log("Nexus-Herkunft konnte nicht gespeichert werden: " + repr(exc))

    # ---- ADIF file for Nexus ----------------------------------------------
    def save_nexus_adif(self) -> None:
        if self._nexus_running or self.sync_busy:
            self.status_var.set(self._tr("Es läuft bereits eine Synchronisierung."))
            return
        try:
            settings = self.nexus_panel.settings()
        except ValueError as exc:
            messagebox.showerror("Nexus", self._tr(str(exc)), parent=self)
            return
        engine = self._nexus_engine or NexusEngine(self.store, self.db)
        everything = engine.count_for_file() == 0
        if everything and engine.count_for_file(everything=True) == 0:
            messagebox.showinfo("Nexus", self._tr(NOTHING_TO_SAVE_TEXT), parent=self)
            return
        if everything:
            refused = int(engine.last_result().get("refused") or 0)
            question = self._tr(
                "Laut letztem Abgleich fehlt in Nexus nichts. Trotzdem das ganze Logbuch speichern, "
                "zum Beispiel für ein neu eingerichtetes Nexus?")
            if refused:
                question = self._tr("{n} von Nexus als doppelt abgelehnt").format(n=refused) + ".\n\n" + question
            if not messagebox.askyesno("Nexus", question, parent=self):
                return
        target = filedialog.asksaveasfilename(
            title=self._tr("ADIF für Nexus speichern"), defaultextension=".adi", initialfile="qsodesk-nexus.adi",
            filetypes=((self._tr("ADIF-Datei"), "*.adi"), (self._tr("Alle Dateien"), "*.*")), parent=self,
        )
        if not target:
            return
        try:
            refuse_log_folder(Path(target), self.profile_manager.log_dirs())
        except ValueError as exc:
            messagebox.showerror("Nexus", self._tr(str(exc)), parent=self)
            return

        def worker():
            try:
                count, error = engine.save_import_file(settings, Path(target), everything=everything), ""
            except Exception as exc:
                count, error = 0, str(exc)
            try:
                self.after(0, lambda: self._nexus_adif_saved(count, error, target))
            except (RuntimeError, tk.TclError):
                pass

        threading.Thread(target=worker, name="nexus-adif", daemon=True).start()

    def _nexus_adif_saved(self, count: int, error: str, target: str) -> None:
        if self.closing:
            return
        if error:
            messagebox.showerror("Nexus", self._tr(error), parent=self)
            return
        if not count:
            messagebox.showinfo("Nexus", self._tr(NOTHING_TO_SAVE_TEXT), parent=self)
            return
        messagebox.showinfo(
            "Nexus",
            self._tr("{n} QSOs gespeichert:\n{file}\n\nBitte in Nexus über „Import ADIF“ einlesen. "
                     "Doppelte erkennt Nexus dabei selbst.").format(n=count, file=target),
            parent=self,
        )
        self._nexus_schedule(0)


class NexusSettingsPanel(ttk.Frame):
    """Card on Schnittstellen -> Nexus."""

    def __init__(self, parent, *, tr, sync_callback, save_callback):
        super().__init__(parent)
        self._panel_tr = tr
        self.enabled_var = tk.BooleanVar(self, value=False)
        self.path_var = tk.StringVar(self)
        self.port_var = tk.StringVar(self, value=str(NEXUS_DEFAULT_PORT))
        self.import_var = tk.BooleanVar(self, value=True)
        self.export_var = tk.BooleanVar(self, value=True)
        self.status_text = tk.StringVar(self)

        self.columnconfigure(0, weight=1, uniform="nexus_cards")
        self.columnconfigure(1, weight=1, uniform="nexus_cards")
        self.rowconfigure(0, weight=1)
        left = ttk.Frame(self, style="Card.TFrame", padding=18)
        left.grid(row=0, column=0, sticky="nsew", padx=(0, 8))
        left.columnconfigure(0, weight=1)
        right = ttk.Frame(self, style="Card.TFrame", padding=18)
        right.grid(row=0, column=1, sticky="nsew", padx=(8, 0))
        right.columnconfigure(0, weight=1)

        ttk.Label(left, text="Nexus-Logbuch", style="CardTitle.TLabel").grid(row=0, column=0, sticky="w")
        ttk.Checkbutton(left, text="Mit Nexus abgleichen", variable=self.enabled_var).grid(
            row=1, column=0, sticky="w", pady=(8, 8))
        ttk.Label(left, text="Logdatei von Nexus (log.adi, wird nur gelesen)", style="Card.TLabel").grid(
            row=2, column=0, sticky="w", pady=(0, 3))
        path_row = ttk.Frame(left, style="Card.TFrame")
        path_row.grid(row=3, column=0, sticky="ew")
        path_row.columnconfigure(0, weight=1)
        ttk.Entry(path_row, textvariable=self.path_var).grid(row=0, column=0, sticky="ew")
        ttk.Button(path_row, text="…", width=3, style="Secondary.TButton", command=self._browse).grid(
            row=0, column=1, padx=(6, 0))
        ttk.Button(path_row, text="Suchen", style="Secondary.TButton", command=self._find).grid(
            row=0, column=2, padx=(6, 0))
        ttk.Checkbutton(left, text="QSOs aus Nexus übernehmen", variable=self.import_var).grid(
            row=4, column=0, sticky="w", pady=(10, 2))
        ttk.Checkbutton(left, text="Neue QSOs an Nexus senden", variable=self.export_var).grid(
            row=5, column=0, sticky="w", pady=2)
        port_row = ttk.Frame(left, style="Card.TFrame")
        port_row.grid(row=6, column=0, sticky="w", pady=(6, 0))
        ttk.Label(port_row, text="UDP-Port von Nexus", style="Card.TLabel").pack(side="left")
        ttk.Entry(port_row, textvariable=self.port_var, width=7).pack(side="left", padx=(8, 0))
        self.sync_button = ttk.Button(
            left, text="Jetzt abgleichen", style="Primary.TButton", command=sync_callback)
        self.sync_button.grid(row=7, column=0, sticky="ew", pady=(12, 0))
        self.adif_button = ttk.Button(
            left, text="ADIF für Nexus speichern …", style="Secondary.TButton", command=save_callback)
        self.adif_button.grid(row=8, column=0, sticky="ew", pady=(6, 0))
        ttk.Label(left, textvariable=self.status_text, style="Card.TLabel", wraplength=480, justify="left").grid(
            row=9, column=0, sticky="ew", pady=(10, 0))

        ttk.Label(right, text="Gut zu wissen", style="CardTitle.TLabel").grid(row=0, column=0, sticky="w")
        ttk.Label(
            right,
            text=(
                "Nexus lädt empfangene QSOs auch zu seinen eigenen Online-Diensten hoch, wenn sie dort eingeschaltet "
                "sind. Lässt du Wavelog oder QSODesk hochladen, schalte die Dienste in Nexus aus."
            ),
            style="Card.TLabel", wraplength=480, justify="left",
        ).grid(row=1, column=0, sticky="ew", pady=(8, 10))
        ttk.Label(
            right,
            text=(
                "Nur neue QSOs werden übertragen. Änderungen und Löschungen bleiben auf der Seite, auf der du sie "
                "machst; ein gelöschtes QSO kommt durch den Abgleich nicht zurück."
            ),
            style="Card.TLabel", wraplength=480, justify="left",
        ).grid(row=2, column=0, sticky="ew", pady=(0, 10))
        ttk.Label(
            right,
            text=(
                "Beide Programme laufen auf diesem PC mit demselben Stationsrufzeichen. In Nexus muss der Empfang "
                "von QSOs anderer Programme eingeschaltet sein (Standard, Port 2239). Fehlen dort mehr als 25 QSOs, "
                "speichere sie als ADIF-Datei und lies sie in Nexus mit „Import ADIF“ ein."
            ),
            style="Card.TLabel", wraplength=480, justify="left",
        ).grid(row=3, column=0, sticky="ew")
        for card in (left, right):
            card.bind("<Configure>", lambda event, c=card: self._rewrap(c, event.width), add="+")

    @staticmethod
    def _rewrap(card, width: int) -> None:
        wrap = max(200, int(width) - 40)
        for child in card.winfo_children():
            if isinstance(child, ttk.Label) and str(child.cget("wraplength") or 0) not in ("0", str(wrap)):
                child.configure(wraplength=wrap)

    def _find(self) -> None:
        self.path_var.set(str(default_nexus_log()))

    def _browse(self) -> None:
        current = self.path_var.get().strip()
        selected = filedialog.askopenfilename(
            parent=self.winfo_toplevel(), title="log.adi",
            initialdir=str((Path(current) if current else default_nexus_log()).parent),
            filetypes=[("ADIF", "*.adi *.adif"), (self._panel_tr("Alle Dateien"), "*.*")],
        )
        if selected:
            self.path_var.set(selected)

    def load(self, settings: NexusSettings) -> None:
        self.enabled_var.set(settings.enabled)
        self.path_var.set(str(settings.log_path or default_nexus_log()))
        self.port_var.set(str(settings.port))
        self.import_var.set(settings.import_enabled)
        self.export_var.set(settings.export_enabled)

    def settings(self) -> NexusSettings:
        """What the card shows; ValueError for a bad port, but only when Nexus is on."""
        path, enabled = self.path_var.get().strip(), bool(self.enabled_var.get())
        try:
            port = parse_port(self.port_var.get())
        except ValueError:
            if enabled:
                raise
            port = NEXUS_DEFAULT_PORT
        return NexusSettings(
            enabled=enabled, log_path=Path(path).expanduser() if path else None, port=port,
            import_enabled=bool(self.import_var.get()), export_enabled=bool(self.export_var.get()),
        )

    def save_to_db(self, db) -> None:
        save_nexus_settings(db, self.settings())

    def show_status(self, text: str) -> None:
        self.status_text.set(text)
