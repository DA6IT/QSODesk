"""Nexus card, timer and live connection in the real main window."""
from __future__ import annotations

import gc
import os
import tempfile
import threading
import time
import tkinter as tk
import unittest
from pathlib import Path
from tkinter import ttk
from unittest import mock

import feature_backup
import feature_nexus
import feature_nexus_engine
import feature_qso_sync
import feature_settings
from data_backup import create_backup
from external_logging import UdpLogEvent, decode_udp_datagram
from feature_nexus_data import NexusSettings, load_nexus_settings, save_nexus_settings
from logger_core import MetadataDB, qso_hash
from test_nexus_sync import START, FakeNexus
from ui_preferences import ENGLISH


def _has_display() -> bool:
    try:
        root = tk.Tk()
    except tk.TclError:
        return False
    root.destroy()
    return True


def _descendants(widget):
    for child in widget.winfo_children():
        yield child
        yield from _descendants(child)


@unittest.skipIf(not _has_display(), "no display for Tk")
class NexusAppTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        env = {"HOME": folder.name, "USERPROFILE": folder.name, "APPDATA": str(self.root / "config"),
               "LOCALAPPDATA": str(self.root / "local"), "XDG_DATA_HOME": str(self.root / "share"),
               "XDG_CONFIG_HOME": str(self.root / "config")}
        self.log: list[str] = []
        self.sent: list[bytes] = []
        self.dialogs = mock.Mock()
        import app as app_module
        for patcher in (
            mock.patch.dict(os.environ, env),
            mock.patch.object(app_module.LoggerApp, "_schedule_startup_tasks", lambda app: None),
            mock.patch.object(app_module.LoggerApp, "_load_cat_runtime_info", lambda app: None),
            mock.patch.object(app_module.LoggerApp, "_load_rotor_runtime_info", lambda app: None),
            mock.patch.object(app_module.LoggerApp, "_start_eqsl_member_refresh", lambda app: None),  # network
            mock.patch.object(tk, "_default_root", None),
            mock.patch.object(feature_nexus, "write_startup_log", self.log.append),
            mock.patch.object(feature_nexus, "messagebox", self.dialogs),
            mock.patch.object(feature_nexus, "NEXUS_SAVED_MS", 20),
            mock.patch.object(feature_nexus, "NEXUS_CONFIRM_MS", 20),
            mock.patch.object(feature_nexus, "NEXUS_SOON_MS", 20),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        (self.root / "config").mkdir()
        self.nexus = FakeNexus(self.root / "config", lambda: time.time() - 100)
        # Worker threads must not free Tk variables of earlier tests.
        gc.collect()
        gc.disable()
        self.addCleanup(gc.enable)
        self.app = app_module.LoggerApp()
        self.addCleanup(self._close)
        self.app.db.set_setting("station_call", "DA6IT")
        self.app.db.set_setting("operator_call", "DA6IT")

    def _close(self):
        app, self.app = self.app, None
        app.country_db._ready.wait(10)
        for thread in threading.enumerate():
            if thread.name.startswith("nexus-"):
                thread.join(10)
        try:
            if not app.closing:  # restoring a backup ends the program itself
                for job in app.tk.splitlist(app.tk.call("after", "info")):
                    app.after_cancel(job)
                app._finalize_close()
        except tk.TclError:
            pass
        # The recorded dialog calls hold the window (parent=...); it must be
        # freed here, not by the garbage collector in some worker thread.
        self.dialogs.reset_mock()
        del app
        gc.collect()

    def pump(self, done, seconds: float = 15.0) -> None:
        """Run the main loop until ``done()``; workers call back through it."""
        end = time.monotonic() + seconds
        state = {"ok": False}

        def check():
            state["ok"] = bool(done())
            if state["ok"] or time.monotonic() > end:
                self.app.quit()
            else:
                self.app.after(10, check)

        self.app.after(1, check)
        self.app.mainloop()
        self.assertTrue(state["ok"], "timed out: " + str(self.log))

    def switch_on(self, **options) -> None:
        save_nexus_settings(self.app.db, NexusSettings(True, self.nexus.path, **options))
        self.app._nexus_settings = load_nexus_settings(self.app.db)
        self.app._nexus_engine = feature_nexus_engine.NexusEngine(
            self.app.store, self.app.db, send=self.receive, running=lambda _port: True,
            settle_seconds=0, import_delay=0,
        )

    def receive(self, port: int, raw: bytes) -> None:
        self.sent.append(raw)
        self.nexus.take(port, raw)

    def idle(self) -> bool:
        return not self.app._nexus_running and not self.app.sync_busy

    def qso(self, call: str, when: int = START) -> dict:
        return {"call": call, "qso_date": time.strftime("%Y-%m-%d", time.gmtime(when)),
                "time_on": time.strftime("%H%M%S", time.gmtime(when)), "band": "20m", "freq": "14.074",
                "mode": "FT8", "rst_sent": "-05", "rst_rcvd": "-07", "station_call": "DA6IT"}

    # ------------------------------------------------------------------
    def test_off_means_no_timer_no_thread_no_socket(self):
        app = self.app
        with mock.patch.object(feature_nexus_engine.socket, "socket") as opened, \
                mock.patch.object(feature_nexus.threading, "Thread") as thread:
            app._nexus_startup()
            app._nexus_qso_saved()
            app._nexus_apply_settings()
            app._nexus_note_udp_qso("Nexus", {"local_id": "x"})
            app.update()
            opened.assert_not_called()
            self.assertEqual([c for c in thread.call_args_list if "nexus" in str(c)], [])
        self.assertIsNone(app._nexus_job)
        self.assertIsNone(app._nexus_engine)
        tables = {r[0] for r in app.db.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertFalse({"nexus_seen", "nexus_local"} & tables)

    def test_startup_imports_and_new_qso_is_sent(self):
        self.nexus.log_qso("OE1ABC", NAME="Jörg")
        self.switch_on()
        self.app._nexus_schedule(0)
        self.pump(lambda: self.idle() and self.app.store.count() == 1)
        saved = self.app.store.add(self.qso("DL1XYZ", START + 3600))
        self.app._notify_qso_saved(saved)
        self.pump(lambda: self.nexus.calls() == ["DL1XYZ", "OE1ABC"] and self.idle())
        self.assertEqual(len(self.sent), 1)
        self.assertIsNotNone(self.app._nexus_job)
        self.dialogs.showerror.assert_not_called()

    def test_live_qso_from_nexus_makes_no_echo(self):
        self.switch_on()
        app = self.app
        app._nexus_schedule(0)
        self.pump(self.idle)
        app.udp_log_receiver = mock.Mock(running=True)
        app.db.set_setting("callbook_source", "disabled")
        generation = app.udp_log_generation
        app._accept_udp_log_event(
            generation, UdpLogEvent("WSJT-X UDP", self.qso("OE1ABC"), ("127.0.0.1", 1), "Nexus"))
        app._accept_udp_log_event(
            generation, UdpLogEvent("WSJT-X UDP", self.qso("DL1XYZ", START + 900), ("127.0.0.1", 1), "WSJT-X"))
        self.assertEqual(app.store.count(), 2, app.udp_log_last_label.cget("text"))
        self.pump(lambda: "DL1XYZ" in self.nexus.calls() and self.idle())
        self.assertEqual(self.nexus.calls(), ["DL1XYZ"])
        self.nexus.log_qso("OE1ABC")
        app.sync_nexus_now()
        self.pump(lambda: self.idle() and not app._nexus_manual_wanted)
        self.assertEqual((app.store.count(), len(self.sent)), (2, 1))

    def receive_udp(self, *qsos: dict, client: str = "Nexus") -> None:
        app = self.app
        app.udp_log_receiver = mock.Mock(running=True)
        app.db.set_setting("callbook_source", "disabled")
        for qso in qsos:
            app._accept_udp_log_event(app.udp_log_generation, UdpLogEvent("UDP", qso, ("127.0.0.1", 1), client))

    def test_ssb_contact_sent_as_two_datagrams_is_one_qso(self):
        app = self.app
        logged = {**self.qso("OE1ABC"), "mode": "SSB", "freq": "14.285", "rst_sent": "59", "rst_rcvd": "57"}
        date, clock = logged["qso_date"].replace("-", ""), logged["time_on"]
        adif = decode_udp_datagram((
            "<PROGRAMID:5>Nexus<EOH><CALL:6>OE1ABC<BAND:3>20m<FREQ:9>14.285000<MODE:3>SSB<SUBMODE:3>USB"
            f"<QSO_DATE:8>{date}<TIME_ON:6>{clock}<RST_SENT:2>59<RST_RCVD:2>57<STATION_CALLSIGN:5>DA6IT<EOR>"
        ).encode()).qsos[0]
        self.receive_udp(logged)
        first = app.store.scan()[0]
        # Uploaded between the two datagrams: the added sideband is a change.
        app.db.set_status(first["local_id"], "synced", wavelog_id=7, last_synced_hash=qso_hash(first))
        self.receive_udp(adif, logged, adif)
        (stored,) = app.store.scan()
        self.assertEqual((stored["local_id"], stored["mode"], stored["rst_rcvd"]), (first["local_id"], "USB", "57"))
        self.assertIn("<MODE:3>SSB<SUBMODE:3>USB", app.store.canonical_path.read_text(encoding="utf-8"))
        self.assertEqual(app.db.get_meta(stored["local_id"])["status"], "modified")
        # A sideband that is there stays, and another contact is another contact.
        self.receive_udp({**adif, "mode": "LSB"}, {**logged, "time_on": "235959"})
        self.assertEqual(sorted(q["mode"] for q in app.store.scan()), ["SSB", "USB"])

    def test_offline_is_silent(self):
        self.nexus.path.unlink()
        self.switch_on()
        for _ in range(3):
            self.app._nexus_start_run(manual=True, may_import=True)
            self.pump(self.idle)
        self.assertEqual(self.log, ["Nexus-Abgleich: missing"])  # once, not once per check
        self.assertIn("nicht gefunden", self.app.nexus_panel.status_text.get())
        self.assertEqual(self.dialogs.mock_calls, [])

    def test_unexpected_error_is_silent_and_releases_the_sync_lock(self):
        self.switch_on()
        with mock.patch.object(self.app._nexus_engine, "run", side_effect=RuntimeError("kaputt")):
            self.app._nexus_start_run(manual=True, may_import=True)
            self.pump(self.idle)
        self.assertEqual(self.log, ["Nexus-Abgleich: RuntimeError('kaputt')"])
        self.assertEqual(self.dialogs.mock_calls, [])

    def test_import_waits_for_a_running_wavelog_sync(self):
        self.nexus.log_qso("OE1ABC")
        self.switch_on()
        app = self.app
        app.sync_busy = True
        app._nexus_schedule(0)
        self.pump(lambda: app._nexus_job is not None and not app._nexus_running and app._nexus_engine._runs)
        self.assertEqual(app.store.count(), 0)
        app.sync_busy = False
        self.pump(lambda: self.idle() and app.store.count() == 1)

    def test_switching_off_ends_the_timer(self):
        self.switch_on()
        self.app._nexus_schedule(60_000)
        self.assertIsNotNone(self.app._nexus_job)
        save_nexus_settings(self.app.db, NexusSettings(False, self.nexus.path))
        self.app._nexus_apply_settings()
        self.assertIsNone(self.app._nexus_job)

    def test_card_saves_settings_and_rejects_a_bad_port(self):
        app = self.app
        panel = app.nexus_panel
        self.assertFalse(panel.enabled_var.get())
        self.assertEqual(panel.path_var.get(), str(self.nexus.path))  # found automatically
        panel.enabled_var.set(True)
        panel.port_var.set("abc")
        app._nexus_save_and_sync()
        self.dialogs.showerror.assert_called_once()
        self.assertFalse(load_nexus_settings(app.db).enabled)
        panel.port_var.set("2240")
        panel.enabled_var.set(True)
        panel.export_var.set(False)
        with mock.patch.object(app, "sync_nexus_now") as run:
            app._nexus_save_and_sync()
        run.assert_called_once()
        self.assertEqual(load_nexus_settings(app.db), NexusSettings(True, self.nexus.path, 2240, True, False))

    def test_bad_port_and_other_settings(self):
        app = self.app
        with mock.patch.object(feature_settings, "messagebox") as boxes, \
                mock.patch.object(app, "_reset_wavelog_monitor"):
            # Nexus is off: its port must not keep anything from being saved.
            app.nexus_panel.port_var.set("")
            app.set_station.set("DK0GN")
            app.set_operator.set("DA6IT")
            app.save_settings()
            boxes.showerror.assert_not_called()
            self.assertEqual(app.db.get_setting("station_call"), "DK0GN")
            self.assertEqual(app.nexus_panel.port_var.get(), "2239")
            # Nexus is on: refused before the first setting is written.
            app.nexus_panel.enabled_var.set(True)
            app.nexus_panel.port_var.set("0")
            app.set_station.set("DA6IT")
            app.save_settings()
            boxes.showerror.assert_called_once()
            self.assertEqual(app.db.get_setting("station_call"), "DK0GN")
            app.nexus_panel.enabled_var.set(False)

    def test_timer_survives_an_error_in_the_window(self):
        self.nexus.log_qso("OE1ABC")
        self.switch_on()
        app = self.app
        with mock.patch.object(app, "refresh_qsos", side_effect=RuntimeError("Fenster")):
            app._nexus_start_run(manual=True, may_import=True)
            self.pump(self.idle)
        self.assertIsNotNone(app._nexus_job)
        self.assertIn("Nexus-Abgleich, Anzeige: RuntimeError('Fenster')", self.log)
        self.assertEqual(app.store.count(), 1)

    def save_adif(self, target: Path | str) -> None:
        self.pump(self.idle)  # a saved file starts a sync, and the button waits for that
        self.dialogs.reset_mock()
        with mock.patch.object(feature_nexus, "filedialog") as files:
            files.asksaveasfilename.return_value = str(target)
            self.app.save_nexus_adif()
        boxes = self.dialogs

        def answered() -> bool:
            declined = boxes.askyesno.called and boxes.askyesno.return_value is False
            return boxes.showinfo.called or boxes.showerror.called or declined

        self.pump(lambda: answered() and not any(t.name == "nexus-adif" for t in threading.enumerate()))

    def test_adif_button_says_what_happens(self):
        app = self.app
        target = self.root / "for-nexus.adi"
        self.save_adif(target)  # empty logbook
        self.dialogs.askyesno.assert_not_called()
        self.assertIn("keine Datei gespeichert", self.dialogs.showinfo.call_args.args[1])
        self.assertFalse(target.exists())

        self.switch_on()
        for index, state in enumerate((feature_nexus_engine.FAILED, feature_nexus_engine.FILED)):
            saved = app.store.add(self.qso(f"DL{index}ABC", START + index * 1000))
            app._nexus_engine.memory.mark([saved["local_id"]], state)
        self.save_adif(target)  # not accepted or in an earlier file: still missing
        self.dialogs.askyesno.assert_not_called()
        self.assertIn("2 QSOs gespeichert", self.dialogs.showinfo.call_args.args[1])
        self.assertTrue(target.exists())
        target.unlink()

        ids = [q["local_id"] for q in app.store.scan()]
        app._nexus_engine.memory.mark(ids[:1], feature_nexus_engine.PRESENT)
        app._nexus_engine.memory.mark(ids[1:], feature_nexus_engine.REFUSED)
        app._nexus_engine._remember(feature_nexus_engine.NexusResult(refused=1))
        self.dialogs.askyesno.return_value = False
        self.save_adif(target)  # nothing missing: asks for the whole logbook
        question = self.dialogs.askyesno.call_args.args[1]
        self.assertIn("1 von Nexus als doppelt abgelehnt", question)
        self.assertIn("fehlt in Nexus nichts", question)
        self.assertFalse(target.exists())

        # Everything arrived while the file dialog was open.
        app._nexus_engine.memory.mark(ids, feature_nexus_engine.FAILED)
        with mock.patch.object(app._nexus_engine, "save_import_file", return_value=0):
            self.save_adif(target)
        self.assertNotIn("0 QSOs", self.dialogs.showinfo.call_args.args[1])
        self.assertIn("keine Datei gespeichert", self.dialogs.showinfo.call_args.args[1])

    def test_no_adif_file_into_a_log_folder(self):
        app = self.app
        app.store.add(self.qso("DL1ABC"))
        other = app.profile_manager.create("Zwei")["id"]
        for folder in (app.store.log_dir, app.profile_manager.default_log_dir(other)):
            target = folder / "export.adi"
            with self.subTest(folder=folder):
                self.save_adif(target)
                self.assertIn("Logordner", self.dialogs.showerror.call_args.args[1])
                with mock.patch.object(feature_qso_sync, "messagebox") as boxes, \
                        mock.patch.object(feature_qso_sync, "filedialog") as files:
                    files.asksaveasfilename.return_value = str(target)
                    app.export_adif()
                    self.assertIn("Logordner", boxes.showerror.call_args.args[1])
                    boxes.reset_mock()
                    with mock.patch.object(app, "_qso_filter", mock.Mock(active=True)), \
                            mock.patch.object(app, "_visible_qso_rows", return_value=[("x",)]), \
                            mock.patch.multiple(app, _qso_view_dirty=False, _qso_write_running=False,
                                                _qso_refresh_running=False):
                        app.export_filtered_adif()
                    self.assertIn("Logordner", boxes.showerror.call_args.args[1])
                self.assertFalse(target.exists())

    def test_restored_backup_switches_the_sync_off(self):
        app = self.app
        self.switch_on()
        backup = self.root / "backup.zip"
        create_backup(app.data_dir, backup, app_version="1.1.0")
        path = app.profile_manager.metadata_path(app.active_profile_id)
        with mock.patch.object(feature_backup, "messagebox") as boxes, \
                mock.patch.object(feature_backup, "filedialog") as files:
            files.askopenfilename.return_value = str(backup)
            boxes.askyesno.return_value = True
            app.restore_data_backup()
            boxes.showerror.assert_not_called()
            message = boxes.showinfo.call_args.args[1]
            boxes.reset_mock()  # holds the window
        self.assertIn("Nexus-Abgleich ist jetzt ausgeschaltet", message)
        restored = MetadataDB(path)
        self.assertFalse(load_nexus_settings(restored).enabled)
        self.assertEqual(load_nexus_settings(restored).log_path, self.nexus.path)
        restored.close()

    def test_everything_is_visible_in_the_smallest_window(self):
        app = self.app
        app.deiconify()
        app.geometry("900x580+0+0")
        app._show_interface("settings_nexus_tab")
        for _ in range(8):
            app.update()
        app._apply_responsive_scale(force=True)
        app.nexus_panel.show_status("Zuletzt geprüft: 27.12.2026 19:44 · " + "3558 QSOs in Nexus · " * 6)
        for _ in range(8):
            app.update()
        panel = app.nexus_panel
        bottom = panel.master.winfo_rooty() + panel.master.winfo_height()
        for widget in _descendants(panel):
            if isinstance(widget, (ttk.Label, ttk.Button, ttk.Entry, ttk.Checkbutton)):
                with self.subTest(widget=str(widget)):
                    self.assertTrue(widget.winfo_viewable())
                    self.assertGreaterEqual(widget.winfo_height(), widget.winfo_reqheight())
                    self.assertLessEqual(widget.winfo_rooty() + widget.winfo_height(), bottom)

    def test_texts_are_translated(self):
        for widget in _descendants(self.app.nexus_panel):
            if isinstance(widget, (ttk.Label, ttk.Button, ttk.Checkbutton)) and not str(
                    widget.cget("textvariable")):
                text = str(widget.cget("text"))
                if text != "…":
                    self.assertIn(text, ENGLISH)
        from feature_nexus_data import PROBLEM_TEXTS
        for text in PROBLEM_TEXTS.values():
            self.assertIn(text, ENGLISH)


if __name__ == "__main__":
    unittest.main()
