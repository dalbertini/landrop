#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
LanDrop — transfert de fichiers et de texte sur le réseau local.

Esprit Dukto R6, en moderne et minimal :
  * découverte automatique des machines (broadcast UDP dirigé)
  * transfert direct TCP, rapide (stream 1 Mo)
  * glisser-déposer de fichiers ou dossiers (tkinterdnd2, windnd en secours)
  * envoi/réception de texte et du presse-papiers
  * icône dans la barre système

Aucune donnée ne sort du réseau local. Aucun compte. Aucun serveur.
"""

import json
import os
import platform
import queue
import socket
import struct
import threading
import time
from pathlib import Path

APP = "LanDrop"
VER = "1.4"
UDP_PORT = 5470          # découverte
BEACON_INTERVAL = 3.0    # secondes entre chaque annonce
TCP_BASE = 5471          # premier port TCP essayé
CHUNK = 1 << 20          # 1 Mo par lecture
PEER_TIMEOUT = 12         # secondes avant qu'un pair disparaisse
MY_NAME = platform.node() or "PC"
MY_ID = f"{MY_NAME}/{os.getusername() if hasattr(os, 'getusername') else ''}"

# Dossier où atterrissent les fichiers reçus
def recv_dir() -> Path:
    dl = Path.home() / "Downloads"
    base = dl if dl.exists() else Path.home()
    d = base / "LanDrop"
    d.mkdir(parents=True, exist_ok=True)
    return d


# ---------------------------------------------------------------- utilitaires

def human(n: int) -> str:
    x = float(n)
    for u in ("o", "Ko", "Mo", "Go"):
        if x < 1024:
            return f"{x:.0f} {u}" if u == "o" else f"{x:.1f} {u}"
        x /= 1024
    return f"{x:.1f} To"


def sanitize_rel(name: str) -> Path:
    """Nettoie un chemin relatif reçu (anti traversal, caractères interdits)."""
    parts = []
    for part in name.replace("\\", "/").split("/"):
        p = part.strip()
        if p in ("", ".", ".."):
            continue
        p = "".join(c for c in p if c not in '<>:"|?*').strip()
        if p:
            parts.append(p)
    return Path(*parts) if parts else Path("fichier")


def unique_path(dest: Path) -> Path:
    if not dest.exists():
        return dest
    i = 1
    while True:
        cand = dest.with_name(f"{dest.stem} ({i}){dest.suffix}")
        if not cand.exists():
            return cand
        i += 1


def lan_broadcast_addr() -> str:
    """
    Adresse de broadcast *dirigée* du réseau principal (ex. 192.168.1.255).

    v1.1 : émettre vers 255.255.255.255 envoie sur TOUTES les interfaces,
    y compris les cartes virtuelles (VirtualBox, WSL, Hyper-V, VPN), ce qui
    peut provoquer une tempête de broadcast. On cible uniquement le vrai
    réseau local.
    """
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("10.255.255.255", 1))   # aucun paquet n'est réellement envoyé
        ip = s.getsockname()[0]
        s.close()
        if ip and not ip.startswith("127."):
            return f"{ip.rsplit('.', 1)[0]}.255"
    except OSError:
        pass
    return "255.255.255.255"


# --------------------------------------------------------------------- réseau

class Net:
    """Découverte UDP + serveur TCP + envois."""

    def __init__(self, on_peers, on_text, on_status, on_notify):
        self.on_peers = on_peers        # [(name, ip, tcp, id)]
        self.on_text = on_text          # (text, from_name)
        self.on_status = on_status      # str
        self.on_notify = on_notify      # (title, message)
        self.running = False
        self.peers = {}                 # id -> {name, ip, tcp, ts}
        self.lock = threading.Lock()
        self.tcp_port = TCP_BASE

    # -- démarrage ---------------------------------------------------------

    def start(self):
        self.running = True
        self.tcp_port = self._bind_tcp()
        if self.tcp_port is None:
            raise OSError("Impossible d'ouvrir un port TCP (5471-5490)")
        threading.Thread(target=self._discover, daemon=True).start()
        threading.Thread(target=self._serve, daemon=True).start()

    def stop(self):
        self.running = False

    # -- découverte --------------------------------------------------------

    def _discover(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        except OSError:
            pass
        try:
            s.bind(("", UDP_PORT))
        except OSError:
            self.on_status("Port découverte occupé, LanDrop ne voit personne.")
            return
        s.settimeout(0.5)
        bcast = lan_broadcast_addr()
        last_beacon = 0.0
        while self.running:
            now = time.time()
            if now - last_beacon >= BEACON_INTERVAL:
                last_beacon = now
                msg = json.dumps({
                    "app": APP, "ver": VER, "id": MY_ID,
                    "name": MY_NAME, "tcp": self.tcp_port,
                }).encode("utf-8")
                try:
                    s.sendto(msg, (bcast, UDP_PORT))
                except OSError:
                    pass
            for _ in range(int(BEACON_INTERVAL / 0.5)):
                if not self.running:
                    break
                try:
                    data, addr = s.recvfrom(4096)
                    d = json.loads(data.decode("utf-8"))
                    if d.get("app") == APP and d.get("id") != MY_ID:
                        with self.lock:
                            self.peers[d["id"]] = {
                                "name": d.get("name", "?"),
                                "ip": addr[0],
                                "tcp": int(d.get("tcp", 0)),
                                "ts": time.time(),
                            }
                        self._push_peers()
                except socket.timeout:
                    pass
                except Exception:
                    time.sleep(0.2)
            now = time.time()
            with self.lock:
                gone = [k for k, v in self.peers.items() if now - v["ts"] > PEER_TIMEOUT]
                for k in gone:
                    del self.peers[k]
            if gone:
                self._push_peers()

    def _push_peers(self):
        with self.lock:
            lst = [
                (v["name"], v["ip"], v["tcp"], k)
                for k, v in self.peers.items()
            ]
        lst.sort()
        self.on_peers(lst)

    def get_peers(self):
        with self.lock:
            return [
                (v["name"], v["ip"], v["tcp"], k)
                for k, v in self.peers.items()
            ]

    # -- serveur TCP -------------------------------------------------------

    def _bind_tcp(self):
        srv = None
        for p in range(TCP_BASE, TCP_BASE + 20):
            try:
                cand = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                cand.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                cand.bind(("", p))
                cand.listen(8)
                srv = cand
                break
            except OSError:
                cand.close()
                continue
        if srv is None:
            return None
        self._srv = srv
        return srv.getsockname()[1]

    def _serve(self):
        srv = self._srv
        srv.settimeout(1.0)
        while self.running:
            try:
                conn, addr = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle, args=(conn, addr), daemon=True).start()
        srv.close()

    def _handle(self, conn, addr):
        try:
            f = conn.makefile("rb")
            line = f.readline(1 << 20)
            if not line:
                return
            header = json.loads(line.decode("utf-8"))
            if header.get("type") == "text":
                self.on_text(header.get("text", ""), header.get("from", "Inconnu"))
                return
            if header.get("type") != "files":
                return
            files = header.get("files", [])
            for i, fi in enumerate(files):
                raw = f.read(8)
                if len(raw) != 8:
                    return
                prefix = struct.unpack(">Q", raw)[0]
                rel = sanitize_rel(fi["name"])
                size = int(fi["size"])
                if prefix != size:
                    self.on_status("Flux incohérent, abandon.")
                    return
                dest = unique_path(recv_dir() / rel)
                dest.parent.mkdir(parents=True, exist_ok=True)
                remaining = size
                with open(dest, "wb") as out:
                    while remaining > 0:
                        b = f.read(min(CHUNK, remaining))
                        if not b:
                            break
                        out.write(b)
                        remaining -= len(b)
                        done = size - remaining
                        self.on_status(
                            f"Réception {rel.name} — {done * 100 // max(size, 1)}%"
                        )
                if remaining:
                    dest.unlink(missing_ok=True)
                    self.on_status(f"Transfert interrompu : {rel.name}")
                else:
                    self.on_notify(
                        "Fichier reçu",
                        f"{rel.name} ({human(size)}) de {header.get('from', 'Inconnu')}",
                    )
            self.on_status("Réception terminée")
        except Exception as e:
            self.on_status(f"Erreur de réception : {e}")
        finally:
            try:
                conn.close()
            except OSError:
                pass

    # -- envois ------------------------------------------------------------

    def _collect(self, paths):
        """Aplatit fichiers et dossiers en liste [(relname, path, size)]."""
        out = []
        for raw in paths:
            p = Path(os.fsdecode(raw) if isinstance(raw, bytes) else raw)
            if p.is_file():
                out.append((p.name, p, p.stat().st_size))
            elif p.is_dir():
                for q in p.rglob("*"):
                    if q.is_file():
                        out.append((str(q.relative_to(p.parent)), q, q.stat().st_size))
        return out

    def send_files(self, peer, paths):
        name, ip, port, _ = peer
        try:
            items = self._collect(paths)
            if not items:
                self.on_status("Rien à envoyer.")
                return
            total = sum(s for _, _, s in items)
            self.on_status(f"Connexion à {name}…")
            with socket.create_connection((ip, port), timeout=5) as sock:
                header = {
                    "app": APP, "ver": VER, "type": "files",
                    "from": MY_NAME,
                    "files": [{"name": r, "size": s} for r, _, s in items],
                }
                sock.sendall(json.dumps(header).encode("utf-8") + b"\n")
                sent = 0
                last = 0.0
                for rel, p, size in items:
                    sock.sendall(struct.pack(">Q", size))
                    with open(p, "rb") as f:
                        while True:
                            b = f.read(CHUNK)
                            if not b:
                                break
                            sock.sendall(b)
                            sent += len(b)
                            if time.time() - last > 0.3:
                                last = time.time()
                                self.on_status(
                                    f"Envoi vers {name} — {sent * 100 // max(total, 1)}% "
                                    f"({human(sent)}/{human(total)})"
                                )
                self.on_notify("Envoi terminé", f"{human(total)} envoyés à {name}")
                self.on_status("Envoi terminé")
        except Exception as e:
            self.on_status(f"Échec de l'envoi : {e}")

    def send_text(self, peer, text, kind="text"):
        name, ip, port, _ = peer
        try:
            with socket.create_connection((ip, port), timeout=5) as sock:
                header = {
                    "app": APP, "ver": VER, "type": "text",
                    "from": MY_NAME, "text": text,
                }
                sock.sendall(json.dumps(header).encode("utf-8") + b"\n")
            self.on_notify("Texte envoyé", f"Vers {name}")
        except Exception as e:
            self.on_status(f"Échec de l'envoi du texte : {e}")


# ---------------------------------------------------------------- interface

def make_icon_image():
    from PIL import Image, ImageDraw
    img = Image.new("RGBA", (64, 64), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    d.rounded_rectangle([2, 2, 62, 62], 14, fill=(52, 120, 246, 255))
    d.polygon([(32, 12), (46, 30), (18, 30)], fill=(255, 255, 255, 255))
    d.rectangle([28, 26, 36, 50], fill=(255, 255, 255, 255))
    return img


class App:
    def __init__(self):
        # tkinterdnd2 en priorité (Tk étendu), tk.Tk en secours.
        self._has_tkdnd = False
        try:
            import tkinterdnd2
            self.root = tkinterdnd2.Tk()
            self._has_tkdnd = True
        except Exception:
            import tkinter as tk
            self.root = tk.Tk()

        import tkinter as tk
        self.tk_mod = tk
        self.root.title(f"{APP} v{VER}")
        self.root.geometry("380x520")
        self.root.minsize(320, 420)
        self.q = queue.Queue()
        self._dnd_ok = False
        self._dnd_hint = "Glissez ici vos fichiers ou dossiers"
        self.net = Net(
            on_peers=lambda lst: self.q.put(("peers", lst)),
            on_text=lambda t, f: self.q.put(("text", (t, f))),
            on_status=lambda s: self.q.put(("status", s)),
            on_notify=lambda ti, m: self.q.put(("notify", (ti, m))),
        )
        self._build_ui()
        self._start_tray()
        try:
            self.net.start()
        except OSError as e:
            self._status(f"Erreur réseau : {e}")
        self.root.protocol("WM_DELETE_WINDOW", self._hide)
        self.root.after(500, self._hook_dnd)
        self.root.after(300, self._poll)
        self.root.after(1000, self._refresh_peers)
        self._status(f"{APP} v{VER} — recherche des machines…")

    # -- construction ------------------------------------------------------

    def _build_ui(self):
        import tkinter as tk
        r = self.root
        try:
            from PIL import Image, ImageTk
            self._imgtk = ImageTk.PhotoImage(make_icon_image())
            r.iconphoto(True, self._imgtk)
        except Exception:
            pass

        head = tk.Frame(r)
        head.pack(fill="x", padx=14, pady=(12, 4))
        tk.Label(head, text="Machines à proximité",
                 font=("Segoe UI", 11, "bold")).pack(side="left")
        # v1.4 : numéro de version toujours visible
        tk.Label(head, text=f"v{VER}", font=("Segoe UI", 9),
                 fg="#999999").pack(side="right")

        self.lb = tk.Listbox(r, height=6, activestyle="dotbox",
                            font=("Segoe UI", 10))
        self.lb.pack(fill="both", expand=True, padx=14)
        self.lb.bind("<<ListboxSelect>>", lambda e: self._pick_peer())

        self.hint = tk.Label(
            r, text="Glissez ici vos fichiers ou dossiers",
            font=("Segoe UI", 10), fg="#666666", pady=10,
        )
        self.hint.pack(fill="x")

        self.txt = tk.Text(r, height=4, font=("Segoe UI", 10), wrap="word")
        self.txt.pack(fill="x", padx=14)
        bar = tk.Frame(r)
        bar.pack(fill="x", padx=14, pady=6)
        tk.Button(bar, text="Envoyer texte", command=self._send_text)\
            .pack(side="left")
        tk.Button(bar, text="Envoyer presse-papiers", command=self._send_clip)\
            .pack(side="left", padx=6)
        tk.Button(bar, text="Ouvrir le dossier reçu", command=self._open_dir)\
            .pack(side="right")

        # bouton de secours toujours disponible
        tk.Button(r, text="Choisir des fichiers…",
                  command=self._pick_files).pack(pady=(0, 6))

        self.status = tk.Label(r, text="", fg="#888888", anchor="w",
                               font=("Segoe UI", 9))
        self.status.pack(fill="x", side="bottom", padx=14, pady=(0, 8))

    def _hook_dnd(self):
        """Active le glisser-déposer : tkinterdnd2, puis windnd, et signale l'état."""
        if self._has_tkdnd:
            try:
                import tkinterdnd2
                self.root.drop_target_register(tkinterdnd2.DND_FILES)
                self.root.dnd_bind("<<Drop>>", self._on_drop_dnd)
                self._dnd_ok = True
                self._dnd_hint = "Glissez ici vos fichiers ou dossiers"
                self._status(f"{APP} v{VER} — glisser-déposer actif (tkinterdnd2).")
                self._render_peers(self.net.get_peers())
                return
            except Exception as e:
                self._dnd_hint = f"tkinterdnd2 indisponible : {e}"
        # secours : windnd
        try:
            import windnd
            windnd.hook_drop(self.root, self._on_drop)
            self._dnd_ok = True
            self._dnd_hint = "Glissez ici vos fichiers ou dossiers"
            self._status(f"{APP} v{VER} — glisser-déposer actif (windnd).")
        except Exception as e:
            self._dnd_ok = False
            self._dnd_hint = (f"Glisser-déposer indisponible : {e}\n"
                              "Utilisez le bouton « Choisir des fichiers… ».")
            self._status(f"Glisser-déposer indisponible : {e}")
        self._render_peers(self.net.get_peers())

    # -- barre système -----------------------------------------------------

    def _start_tray(self):
        try:
            import pystray
            menu = pystray.Menu(
                pystray.MenuItem("Afficher LanDrop", self._tray_show, default=True),
                pystray.MenuItem(f"À propos (v{VER})", self._about),
                pystray.MenuItem("Dossier reçu", self._open_dir),
                pystray.MenuItem("Quitter", self._tray_quit),
            )
            self.icon = pystray.Icon(APP, make_icon_image(),
                                     f"{APP} v{VER}", menu)
            self.icon.run_detached()
        except Exception:
            self.icon = None

    def _about(self, *a):
        self._notify(f"{APP} v{VER}",
                     "Transfert LAN local, esprit Dukto. MIT.")

    def _tray_show(self, *a):
        self.root.after(0, lambda: (self.root.deiconify(), self.root.lift()))

    def _open_dir(self, *a):
        import subprocess
        d = recv_dir()
        self.root.after(0, lambda: subprocess.Popen(["explorer", str(d)]))

    def _tray_quit(self, *a):
        self.root.after(0, self._quit)

    def _hide(self):
        self.root.withdraw()
        if self.icon:
            try:
                self.icon.notify("LanDrop reste actif dans la barre système.",
                                 "LanDrop")
            except Exception:
                pass

    def _quit(self):
        self.net.stop()
        if self.icon:
            self.icon.stop()
        self.root.destroy()

    # -- actions -----------------------------------------------------------

    def _current_peer(self):
        sel = self.lb.curselection()
        peers = self.net.get_peers()
        if sel:
            i = sel[0]
            if i < len(peers):
                return peers[i]
        if len(peers) == 1:
            return peers[0]
        return None

    def _pick_peer(self):
        self._status(self._peer_desc())

    def _peer_desc(self):
        p = self._current_peer()
        return f"Destinataire : {p[0]} ({p[1]})" if p else "Aucun destinataire sélectionné"

    def _on_drop(self, files):
        peer = self._current_peer()
        if not peer:
            self._status("Sélectionnez d'abord une machine dans la liste.")
            return
        threading.Thread(target=self.net.send_files, args=(peer, files),
                         daemon=True).start()

    def _on_drop_dnd(self, event):
        """Rappel tkinterdnd2 : event.data contient les chemins déposés."""
        try:
            paths = list(self.root.tk.splitlist(event.data))
        except Exception:
            paths = [event.data]
        if paths:
            self._on_drop(paths)

    def _pick_files(self):
        from tkinter import filedialog
        paths = filedialog.askopenfilenames(parent=self.root)
        if paths:
            self._on_drop(list(paths))

    def _send_text(self):
        text = self.txt.get("1.0", "end").strip()
        peer = self._current_peer()
        if not text or not peer:
            self._status(self._peer_desc() if not peer else "Texte vide.")
            return
        threading.Thread(target=self.net.send_text, args=(peer, text),
                         daemon=True).start()

    def _send_clip(self):
        try:
            text = self.root.clipboard_get()
        except Exception:
            self._status("Presse-papiers vide.")
            return
        peer = self._current_peer()
        if not peer:
            self._status(self._peer_desc())
            return
        threading.Thread(target=self.net.send_text, args=(peer, text),
                         daemon=True).start()

    # -- pompe d'événements --------------------------------------------------

    def _poll(self):
        try:
            while True:
                kind, payload = self.q.get_nowait()
                if kind == "peers":
                    self._render_peers(payload)
                elif kind == "status":
                    self._status(payload)
                elif kind == "text":
                    self._got_text(*payload)
                elif kind == "notify":
                    self._notify(*payload)
        except queue.Empty:
            pass
        self.root.after(300, self._poll)

    def _refresh_peers(self):
        self.q.put(("peers", self.net.get_peers()))
        self.root.after(1000, self._refresh_peers)

    def _render_peers(self, peers):
        sel = self.lb.curselection()
        self.lb.delete(0, "end")
        for name, ip, _tcp, _id in peers:
            self.lb.insert("end", f"  {name}  —  {ip}")
        if sel and sel[0] < len(peers):
            self.lb.selection_set(sel[0])
        if not peers:
            self.hint.config(
                text="Aucune machine détectée…\nLancez LanDrop sur un autre PC du réseau.")
        else:
            self.hint.config(text=self._dnd_hint)

    def _status(self, msg):
        self.status.config(text=msg)

    def _got_text(self, text, from_name):
        self.root.clipboard_clear()
        self.root.clipboard_append(text)
        self._notify(f"Texte de {from_name}",
                     "Copié dans le presse-papiers")
        self._status(f"Texte reçu de {from_name} → presse-papiers")

    def _notify(self, title, msg):
        if self.icon:
            try:
                self.icon.notify(msg, title)
            except Exception:
                pass
        self._status(f"{title} — {msg}")

    # -- boucle -------------------------------------------------------------

    def run(self):
        self.root.mainloop()


def main():
    App().run()


if __name__ == "__main__":
    main()
