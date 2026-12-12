"""Test local du protocole LanDrop (sans interface)."""
import sys, tempfile, time
from pathlib import Path
import app

events = []
net1 = app.Net(
    on_peers=lambda l: events.append(("peers", l)),
    on_text=lambda t, f: events.append(("text", (t, f))),
    on_status=lambda s: events.append(("status", s)),
    on_notify=lambda ti, m: events.append(("notify", (ti, m))),
)
net2 = app.Net(
    on_peers=lambda l: None,
    on_text=lambda t, f: None,
    on_status=lambda s: None,
    on_notify=lambda ti, m: None,
)
net1.start()
print("TCP port net1:", net1.tcp_port)

# adresse de broadcast dirigée
print("Broadcast dirigé détecté :", app.lan_broadcast_addr())

# 1) texte
peer = ("test", "127.0.0.1", net1.tcp_port, "x")
net2.send_text(peer, "bonjour monde")
time.sleep(0.5)
assert ("text", ("bonjour monde", app.MY_NAME)) in events, events
print("OK texte")

# 2) fichier simple
tmp = Path(tempfile.mkdtemp())
f = tmp / "hello.txt"
f.write_text("contenu de test " * 1000)
app.recv_dir().mkdir(parents=True, exist_ok=True)
before = set(p.name for p in app.recv_dir().iterdir())
net2.send_files(peer, [f])
time.sleep(1.0)
after = set(p.name for p in app.recv_dir().iterdir())
new = after - before
assert "hello.txt" in new, (new, [e for e in events if e[0]=='status'][-5:])
got = (app.recv_dir() / "hello.txt").read_text()
assert got == f.read_text()
print("OK fichier simple")

# 3) dossier avec sous-dossier
d = tmp / "projet"
(d / "sub").mkdir(parents=True)
(d / "a.txt").write_text("aaa")
(d / "sub" / "b.bin").write_bytes(b"\x00" * 5000)
net2.send_files(peer, [d])
time.sleep(1.5)
base = app.recv_dir()
assert (base / "projet" / "a.txt").exists(), list(base.iterdir())
assert (base / "projet" / "sub" / "b.bin").read_bytes() == b"\x00" * 5000
print("OK dossier")

# 4) grand fichier (5 Mo)
big = tmp / "big.bin"
big.write_bytes(b"\xAB" * (5 * 1024 * 1024))
net2.send_files(peer, [big])
time.sleep(3)
cands = [p for p in base.rglob("big.bin")]
assert cands and cands[0].stat().st_size == 5 * 1024 * 1024, cands
stats = [e[1] for e in events if e[0] == "status" and "%" in e[1]]
assert stats, "pas de progression"
print("OK grand fichier, progression:", stats[-1])

# 5) nettoyage des fichiers de test
for p in [base / "hello.txt", base / "big.bin"]:
    p.unlink(missing_ok=True)
import shutil
shutil.rmtree(base / "projet", ignore_errors=True)

net1.stop()
print("TOUS LES TESTS PASSENT")
