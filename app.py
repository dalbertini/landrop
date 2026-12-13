#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
LanDrop — transfert de fichiers sur le réseau local.

Esprit Dukto R6 : un badge discret, moderne, sans bordure.
  * découverte automatique des machines (broadcast UDP dirigé)
  * transfert direct TCP, rapide (stream 1 Mo)
  * glisser-déposer directement sur la tuile d'une machine
  * diode rouge = premier plan, éteinte sinon (cliquable)
  * transparence à la molette de souris (clic sur le badge puis molette)
  * icône répertoire sur chaque tuile : ouvre le dossier des fichiers reçus
  * icône dans la barre système (« Afficher LanDrop » pour faire popper
    le badge quand il est derrière des fenêtres)
  * journal dans %APPDATA%\\LanDrop\\landrop.log

Le presse-papiers partagé, c'est le travail de Deskflow : LanDrop
ne fait que des fichiers, et le fait bien.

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
from datetime import datetime
from pathlib import Path

APP = "LanDrop"
VER = "1.7.6"
UDP_PORT = 5470          # découverte
BEACON_INTERVAL = 3.0    # secondes entre chaque annonce
TCP_BASE = 5471          # premier port TCP essayé
CHUNK = 1 << 20          # 1 Mo par lecture
PEER_TIMEOUT = 12         # secondes avant qu'un pair disparaisse
MY_NAME = platform.node() or "PC"
MY_ID = f"{MY_NAME}/{os.getusername() if hasattr(os, 'getusername') else ''}"

# ------- palette badge (recette overlay HWiNFO : plateau + transparentcolor)
BG_T = "#010203"          # couleur "transparente" (jamais utilisée ailleurs)
PANEL = "#2b2d31"         # plateau
FG = "#e3e5e8"            # texte principal
MUTED = "#9aa0a6"         # texte secondaire
LED_ON = "#e74c3c"        # diode : rouge = premier plan
LED_OFF = "#3a3d42"       # diode éteinte
ICON_BACK = "#565b63"     # icône dossier : panneau arrière
ICON_FRONT = "#b8bdc4"    # icône dossier : panneau avant
ICON_BACK_H = "#8a9099"   # icône dossier : arrière au survol
ICON_FRONT_H = "#ffffff"  # icône dossier : avant au survol
LOGO_COLORS = ["#3478f6", "#2ecc71", "#e67e22", "#9b59b3",
               "#1abc9c", "#e84393", "#f1c40f", "#e74c3c"]

W = 190                   # largeur du badge (px) — alignée sur hwinfo-overlay
HEADER = 32               # hauteur de l'en-tête (diode + titre)
ROW = 46                  # hauteur d'une tuile machine
PAD = 10                  # marge interne
RADIUS = 10               # rayon des coins du plateau

# ------------------------------------------------------------------ journal

def log_path() -> Path:
    base = os.environ.get("APPDATA")
    base = Path(base) if base else Path.home()
    d = base / "LanDrop"
    d.mkdir(parents=True, exist_ok=True)
    return d / "landrop.log"


def log(msg: str):
    try:
        with open(log_path(), "a", encoding="utf-8") as f:
            f.write(f"[{datetime.now().strftime('%d/%m %H:%M:%S')}] {msg}\n")
    except OSError:
        pass


# Dossier où atterrissent les fichiers reçus
def recv_dir() -> Path:
    dl = Path.home() / "Downloads"
    base = dl if dl.exists() else Path.home()
    d = base / "LanDrop"
    d.mkdir(parents=True, exist_ok=True)
    return d


# ------------------------------------------------------------------ configuration

def config_path() -> Path:
    base = os.environ.get("APPDATA")
    base = Path(base) if base else Path.home()
    d = base / "LanDrop"
    d.mkdir(parents=True, exist_ok=True)
    return d / "config.json"


def load_config() -> dict:
    try:
        return json.loads(config_path().read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_config(cfg: dict):
    try:
        config_path().write_text(
            json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
    except OSError:
        pass


# ---------------------------------------------------------------- utilitaires

def human(n: float) -> str:
    x = float(n)
    for u in ("o", "Ko", "Mo", "Go"):
        if x < 1024:
            return f"{x:.0f} {u}" if u == "o" else f"{x:.1f} {u}".replace(".", ",")
        x /= 1024
    return f"{x:.1f} To".replace(".", ",")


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
    Broadcast *dirigé* du réseau principal (ex. 192.168.1.255).
    255.255.255.255 part sur toutes les interfaces, cartes virtuelles
    comprises, et peut perturber certains routeurs.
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


def logo_color(peer_id: str) -> str:
    return LOGO_COLORS[hash(peer_id) % len(LOGO_COLORS)]


def initials(name: str) -> str:
    parts = [p for p in name.replace("-", " ").split() if p]
    return ("".join(p[0] for p in parts[:2]) or name[:2] or "?").upper()


# --------------------------------------------------------------------- réseau

class Net:
    """Découverte UDP + serveur TCP + envois, avec annulation."""

    def __init__(self, on_peers, on_notify):
        self.on_peers = on_peers        # [(name, ip, tcp, id)]
        self.on_notify = on_notify      # (title, message)
        self.running = False
        self.peers = {}                 # id -> {name, ip, tcp, ts}
        self.lock = threading.Lock()
        self.tcp_port = TCP_BASE
        self._active = None             # socket du transfert en cours
        self._cancelled = False

    def start(self):
        self.running = True
        self.tcp_port = self._bind_tcp()
        if self.tcp_port is None:
            raise OSError("Impossible d'ouvrir un port TCP (5471-5490)")
        log(f"démarrage : TCP {self.tcp_port}, broadcast vers {lan_broadcast_addr()}")
        threading.Thread(target=self._discover, daemon=True).start()
        threading.Thread(target=self._serve, daemon=True).start()

    def stop(self):
        self.running = False

    def cancel_active(self):
        """Annule le transfert en cours (envoi ou réception)."""
        self._cancelled = True
        s = self._active
        if s:
            try:
                s.close()
            except OSError:
                pass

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
            self.on_notify("LanDrop", "Port découverte occupé.")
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
        self._cancelled = False
        with self.lock:
            self._active = conn
        try:
            f = conn.makefile("rb")
            line = f.readline(1 << 20)
            if not line:
                return
            header = json.loads(line.decode("utf-8"))
            if header.get("type") == "text":
                # ignoré : LanDrop ne gère plus que des fichiers (Deskflow
                # s'occupe du presse-papiers). Compatibilité protocole.
                log("texte reçu d'une ancienne version — ignoré")
                return
            if header.get("type") != "files":
                return
            files = header.get("files", [])
            log(f"fichiers REÇUS de {header.get('from', '?')} : {len(files)} élément(s)")
            for i, fi in enumerate(files):
                raw = f.read(8)
                if len(raw) != 8:
                    return
                prefix = struct.unpack(">Q", raw)[0]
                rel = sanitize_rel(fi["name"])
                size = int(fi["size"])
                if prefix != size:
                    return
                dest = unique_path(recv_dir() / rel)
                dest.parent.mkdir(parents=True, exist_ok=True)
                remaining = size
                try:
                    with open(dest, "wb") as out:
                        while remaining > 0:
                            b = f.read(min(CHUNK, remaining))
                            if not b:
                                break
                            out.write(b)
                            remaining -= len(b)
                except Exception:
                    remaining = 1   # connexion coupée : force la voie "interrompu"
                if remaining:
                    try:
                        dest.unlink(missing_ok=True)
                    except OSError:
                        pass
                    if self._cancelled:
                        self.on_notify("Réception", "Annulée.")
                    else:
                        self.on_notify("LanDrop", f"Transfert interrompu : {rel.name}")
                    return
                self.on_notify(
                    "Fichier reçu",
                    f"{rel.name} ({human(size)}) de {header.get('from', 'Inconnu')}",
                )
            self.on_notify("Réception", "Terminée.")
        except Exception as e:
            log(f"erreur réception : {e!r}")
            self.on_notify("LanDrop", f"Erreur de réception : {e}")
        finally:
            with self.lock:
                self._active = None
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
        self._cancelled = False
        try:
            items = self._collect(paths)
            if not items:
                return
            total = sum(s for _, _, s in items)
            log(f"envoi fichiers vers {name} {ip}:{port} — {len(items)} élément(s), {human(total)}")
            sock = socket.create_connection((ip, port), timeout=5)
            with self.lock:
                self._active = sock
            with sock:
                header = {
                    "app": APP, "ver": VER, "type": "files",
                    "from": MY_NAME,
                    "files": [{"name": r, "size": s} for r, _, s in items],
                }
                sock.sendall(json.dumps(header).encode("utf-8") + b"\n")
                for rel, p, size in items:
                    sock.sendall(struct.pack(">Q", size))
                    with open(p, "rb") as f:
                        while True:
                            b = f.read(CHUNK)
                            if not b:
                                break
                            sock.sendall(b)
            with self.lock:
                self._active = None
            if not self._cancelled:
                log(f"envoi fichiers OK vers {name}")
                self.on_notify("Envoi terminé", f"{human(total)} envoyés à {name}")
            else:
                self.on_notify("LanDrop", "Envoi annulé.")
        except Exception as e:
            with self.lock:
                self._active = None
            log(f"échec envoi fichiers vers {name} : {e!r}")
            if self._cancelled:
                self.on_notify("LanDrop", "Envoi annulé.")
            else:
                self.on_notify("LanDrop", f"Échec de l'envoi : {e}")


# ---------------------------------------------------------------- interface

def make_icon_image(accent="#3478f6"):
    from PIL import Image, ImageDraw
    img = Image.new("RGBA", (64, 64), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    r, g, b = tuple(int(accent[i:i + 2], 16) for i in (1, 3, 5))
    d.rounded_rectangle([2, 2, 62, 62], 14, fill=(r, g, b, 255))
    d.polygon([(32, 12), (46, 30), (18, 30)], fill=(255, 255, 255, 255))
    d.rectangle([28, 26, 36, 50], fill=(255, 255, 255, 255))
    return img


def make_folder_image(front, back, size=(26, 24)):
    """
    Icône « folder open » (inspirée de Material Symbols, Google Fonts) :
    dos de dossier avec languette + volet avant ouvert en biais.
    Rendue en 128 px puis réduite : anti-aliasing propre.
    """
    from PIL import Image, ImageDraw
    S = 128
    img = Image.new("RGBA", (S, S), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    fr, fg_, fb = tuple(int(front[i:i + 2], 16) for i in (1, 3, 5))
    br, bg_, bb = tuple(int(back[i:i + 2], 16) for i in (1, 3, 5))
    # dos du dossier + languette (ton sombre) — resserré en largeur : aspect carré
    d.rounded_rectangle([22, 36, 106, 112], 14, fill=(br, bg_, bb, 255))
    d.rounded_rectangle([22, 22, 60, 48], 10, fill=(br, bg_, bb, 255))
    # volet avant ouvert : bord supérieur incliné vers la droite (ton clair)
    d.polygon([(22, 62), (66, 62), (82, 44), (106, 44),
               (106, 106), (22, 106)],
              fill=(fr, fg_, fb, 255))
    return img.resize(size, Image.LANCZOS)


class Badge:
    """Badge sans bordure : plateau arrondi, diode, tuiles machines."""

    def __init__(self):
        self.cfg = load_config()
        self.topmost = bool(self.cfg.get("topmost", True))
        self.alpha = float(self.cfg.get("alpha", 0.95))

        self._has_tkdnd = False
        try:
            import tkinterdnd2
            self.root = tkinterdnd2.Tk()
            self._has_tkdnd = True
        except Exception:
            import tkinter as tk
            self.root = tk.Tk()

        import tkinter as tk
        self.tk = tk
        self.root.overrideredirect(True)
        self.root.title(f"{APP} v{VER}")
        self.root.configure(bg=BG_T)
        try:
            self.root.attributes("-transparentcolor", BG_T)
            self.root.attributes("-alpha", self.alpha)
        except Exception:
            pass
        self.root.attributes("-topmost", self.topmost)

        self.q = queue.Queue()
        self.net = Net(
            on_peers=lambda lst: self.q.put(lst),
            on_notify=lambda ti, m: self.q.put(("notify", (ti, m))),
        )
        self.rows = []              # [(peer, y0, y1)]
        self._drag = None

        # icônes dossier (normale / survol). ATTENTION : une image PIL se
        # convertit pour Tk via ImageTk.PhotoImage, PAS tk.PhotoImage.
        # Les objets sont mémorisés sur self pour éviter le garbage collector.
        self._folder_img = None
        self._folder_img_h = None
        try:
            from PIL import ImageTk
            self._folder_img = ImageTk.PhotoImage(
                make_folder_image(ICON_FRONT, ICON_BACK))
            self._folder_img_h = ImageTk.PhotoImage(
                make_folder_image(ICON_FRONT_H, ICON_BACK_H))
        except Exception as e:
            log(f"icône dossier PNG indisponible : {e!r}")

        self.canvas = tk.Canvas(self.root, bg=BG_T, highlightthickness=0, bd=0)
        self.canvas.pack(fill="both", expand=True)
        self._bind_canvas()

        self._start_tray()
        try:
            self.net.start()
        except OSError as e:
            log(f"erreur réseau au démarrage : {e!r}")
            self.on_notify("LanDrop", f"Erreur réseau : {e}")

        self._apply_pos()
        self._layout()
        self.root.after(300, self._poll)
        if self.topmost:
            self.root.after(15000, self._reassert_topmost)

        # glisser-déposer
        try:
            if self._has_tkdnd:
                import tkinterdnd2
                self.root.drop_target_register(tkinterdnd2.DND_FILES)
                self.root.dnd_bind("<<Drop>>", self._on_drop_dnd)
            else:
                import windnd
                windnd.hook_drop(self.root, lambda fs: self._on_drop(fs))
        except Exception as e:
            log(f"glisser-déposer indisponible : {e!r}")
            self.on_notify("LanDrop", "Glisser-déposer indisponible.")

    # -- dessin ------------------------------------------------------------

    def _rounded_plate(self, c, w, h):
        """Plateau à coins arrondis (2 bandes + 4 coins)."""
        kw = dict(fill=PANEL, outline="")
        r = RADIUS
        c.create_rectangle(r, 0, w - r, h, **kw)
        c.create_rectangle(0, r, w, h - r, **kw)
        for cx, cy in ((r, r), (w - r, r), (r, h - r), (w - r, h - r)):
            c.create_oval(cx - r, cy - r, cx + r, cy + r, **kw)

    def _folder_icon(self, c, cx, cy):
        """Icône dossier « folder open » cliquable, centrée en (cx, cy)."""
        if self._folder_img:
            it = c.create_image(cx, cy, image=self._folder_img)
            c.tag_bind(it, "<Button-1>", lambda e: self._open_dir())
            c.tag_bind(it, "<Enter>", lambda e: (
                c.itemconfig(it, image=self._folder_img_h),
                c.config(cursor="hand2")))
            c.tag_bind(it, "<Leave>", lambda e: (
                c.itemconfig(it, image=self._folder_img),
                c.config(cursor="")))
            return
        # secours vectoriel si PIL manque
        items = [
            c.create_rectangle(cx - 10, cy - 8, cx - 1, cy - 2,
                               fill=ICON_BACK, outline=""),
            c.create_rectangle(cx - 10, cy - 5, cx + 10, cy + 8,
                               fill=ICON_FRONT, outline=""),
        ]
        for it in items:
            c.tag_bind(it, "<Button-1>", lambda e: self._open_dir())
            c.tag_bind(it, "<Enter>", lambda e: c.config(cursor="hand2"))
            c.tag_bind(it, "<Leave>", lambda e: c.config(cursor=""))

    def _layout(self):
        peers = self.net.get_peers()
        c = self.canvas
        c.delete("all")
        h = HEADER + len(peers) * ROW + PAD + 6
        if not peers:
            h = HEADER + 2 * ROW + PAD + 6
        self.root.geometry(f"{W}x{h}")
        c.config(width=W, height=h)
        self._rounded_plate(c, W, h)

        # en-tête : diode + titre
        led = LED_ON if self.topmost else LED_OFF
        self.led_items = [
            c.create_oval(12, HEADER // 2 - 5, 22, HEADER // 2 + 5,
                          fill=led, outline=""),
        ]
        for it in self.led_items:
            c.tag_bind(it, "<Button-1>", self._toggle_pin)
            c.tag_bind(it, "<Enter>", lambda e: c.config(cursor="hand2"))
            c.tag_bind(it, "<Leave>", lambda e: c.config(cursor=""))
        c.create_text(32, HEADER // 2, anchor="w",
                      text=f"LanDrop  v{VER}",
                      font=("Segoe UI", 8), fill=MUTED)

        # tuiles machines
        self.rows = []
        y = HEADER
        if not peers:
            c.create_text(W // 2, HEADER + ROW, text="Aucune machine détectée…",
                          font=("Segoe UI", 8), fill=MUTED)
        for peer in peers:
            name, ip, _tcp, pid = peer
            y1 = y + ROW
            color = logo_color(pid)
            # pastille logo
            lx, ly = PAD + 4, y + (ROW - 28) // 2
            c.create_rectangle(lx, ly, lx + 28, ly + 28, fill=color, outline="")
            c.create_text(lx + 14, ly + 14, text=initials(name),
                          font=("Segoe UI Semibold", 10), fill="#ffffff")
            # nom + ip
            tx = lx + 38
            c.create_text(tx, y + ROW // 2 - 7, anchor="w", text=name,
                          font=("Segoe UI Semibold", 10), fill=FG)
            c.create_text(tx, y + ROW // 2 + 9, anchor="w", text=ip,
                          font=("Segoe UI", 8), fill=MUTED)
            # zone du clic droit (dessinée avant l'icône pour rester dessous)
            tag = f"row{len(self.rows)}"
            c.create_rectangle(0, y, W, y1, fill="", outline="", tags=tag)
            c.tag_bind(tag, "<Button-3>", self._plate_menu)
            # icône répertoire à droite : ouvre le dossier des fichiers reçus
            self._folder_icon(c, W - 26, y + ROW // 2)
            self.rows.append((peer, y, y1))
            y = y1

    # -- interactions ------------------------------------------------------

    def _bind_canvas(self):
        c = self.canvas
        c.bind("<Button-1>", self._on_click)
        c.bind("<B1-Motion>", self._on_drag)
        c.bind("<ButtonRelease-1>", self._on_release)
        c.bind("<Button-3>", self._on_rightclick)
        # transparence à la molette (le clic donne le focus au badge :
        # Windows ne livre WM_MOUSEWHEEL qu'à la fenêtre focalisée)
        self.root.bind_all("<MouseWheel>", self._wheel)

    def _wheel(self, e):
        notches = e.delta // 120
        if notches:
            self._alpha(notches * 0.05)

    def _on_click(self, e):
        # le clic donne le focus au badge (nécessaire pour la molette)
        try:
            self.root.focus_set()
        except Exception:
            pass
        # et démarre le déplacement si on n'a pas cliqué une tuile/la diode
        self._drag = (e.x_root - self.root.winfo_rootx(),
                      e.y_root - self.root.winfo_rooty())

    def _on_drag(self, e):
        if not self._drag:
            return
        dx, dy = self._drag
        x = e.x_root - dx
        y = e.y_root - dy
        self.root.geometry(f"+{x}+{y}")

    def _on_release(self, e):
        if self._drag:
            self._drag = None
            self.cfg["pos"] = [self.root.winfo_rootx(), self.root.winfo_rooty()]
            save_config(self.cfg)

    def _apply_pos(self):
        pos = self.cfg.get("pos")
        if pos:
            try:
                self.root.geometry(f"+{int(pos[0])}+{int(pos[1])}")
            except Exception:
                pass

    def _peer_at(self, y):
        for peer, y0, y1 in self.rows:
            if y0 <= y < y1:
                return peer
        return None

    def _target(self, y=None):
        if y is not None:
            p = self._peer_at(y)
            if p:
                return p
        if len(self.rows) == 1:
            return self.rows[0][0]
        return None

    def _on_rightclick(self, e):
        self._plate_menu(e)

    def _plate_menu(self, e, *a):
        m = self.tk.Menu(self.root, tearoff=0, bg=PANEL, fg=FG, bd=0,
                         activebackground=LED_ON, activeforeground="#fff",
                         font=("Segoe UI", 9))
        if self.topmost:
            m.add_command(label="Diode : au premier plan ✓", command=self._toggle_pin)
        else:
            m.add_command(label="Diode : mettre au premier plan", command=self._toggle_pin)
        m.add_separator()
        m.add_command(label="Dossier reçu", command=self._open_dir)
        m.add_command(label="Ouvrir le journal", command=self._open_log)
        m.add_separator()
        m.add_command(label="Quitter", command=self._quit)
        try:
            m.tk_popup(e.x_root, e.y_root)
        finally:
            m.grab_release()

    def _alpha(self, d):
        self.alpha = min(1.0, max(0.4, self.alpha + d))
        self.cfg["alpha"] = round(self.alpha, 3)
        save_config(self.cfg)
        try:
            self.root.attributes("-alpha", self.alpha)
        except Exception:
            pass

    # -- diode / premier plan ----------------------------------------------

    def _toggle_pin(self, *a):
        self.topmost = not self.topmost
        self.cfg["topmost"] = self.topmost
        save_config(self.cfg)
        self.root.attributes("-topmost", self.topmost)
        self._layout()

    def _pop(self):
        """Hisse le badge au-dessus de tout, même diode éteinte (300 ms)."""
        r = self.root
        r.deiconify()
        r.lift()
        r.attributes("-topmost", True)
        if not self.topmost:
            r.after(300, lambda: r.attributes("-topmost", self.topmost))

    def _reassert_topmost(self):
        """Windows ne garantit pas le topmost dans le temps (leçon overlay)."""
        if self.topmost and self.net.running:
            self.root.attributes("-topmost", True)
        self.root.after(15000, self._reassert_topmost)

    # -- glisser-déposer ----------------------------------------------------

    def _on_drop(self, files):
        y = self.root.winfo_pointery() - self.root.winfo_rooty()
        peer = self._target(y)
        if not peer:
            self.on_notify("LanDrop", "Déposez sur la tuile d'une machine.")
            return
        threading.Thread(target=self.net.send_files, args=(peer, files),
                         daemon=True).start()

    def _on_drop_dnd(self, event):
        try:
            paths = list(self.root.tk.splitlist(event.data))
        except Exception:
            paths = [event.data]
        if paths:
            self._on_drop(paths)

    # -- barre système ------------------------------------------------------

    def _start_tray(self):
        try:
            import pystray
            menu = pystray.Menu(
                # action par défaut (gras) : fait popper le badge
                pystray.MenuItem("Afficher LanDrop", self._tray_show, default=True),
                pystray.MenuItem("Dossier reçu", self._open_dir),
                pystray.MenuItem("Ouvrir le journal", self._open_log),
                pystray.MenuItem(f"À propos (v{VER})", self._about),
                pystray.MenuItem("Quitter", self._tray_quit),
            )
            self.icon = pystray.Icon(APP, make_icon_image(),
                                     f"{APP} v{VER}", menu)
            self.icon.run_detached()
        except Exception as e:
            log(f"pas d'icône barre système : {e!r}")
            self.icon = None

    def _tray_show(self, *a):
        self.root.after(0, self._pop)

    def _about(self, *a):
        self.on_notify(f"{APP} v{VER}",
                       "Badge de transfert LAN, esprit Dukto. MIT.")

    def _open_dir(self, *a):
        import subprocess
        d = recv_dir()
        self.root.after(0, lambda: subprocess.Popen(["explorer", str(d)]))

    def _open_log(self, *a):
        import subprocess
        self.root.after(0, lambda: subprocess.Popen(
            ["notepad", str(log_path())]))

    def _tray_quit(self, *a):
        self.root.after(0, self._quit)

    def _quit(self):
        self.net.stop()
        if self.icon:
            self.icon.stop()
        self.root.destroy()

    # -- notifications ------------------------------------------------------

    def on_notify(self, title, msg):
        self.q.put(("notify", (title, msg)))

    # -- pompe d'événements --------------------------------------------------

    def _poll(self):
        try:
            while True:
                item = self.q.get_nowait()
                if isinstance(item, list):
                    self._layout()
                else:
                    kind, payload = item
                    if kind == "notify":
                        title, msg = payload
                        if self.icon:
                            try:
                                self.icon.notify(msg, title)
                            except Exception:
                                pass
        except queue.Empty:
            pass
        self.root.after(300, self._poll)

    def run(self):
        self.root.mainloop()


def main():
    Badge().run()


if __name__ == "__main__":
    main()
