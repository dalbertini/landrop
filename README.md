# LanDrop

Transfert de fichiers et de texte sur le réseau local, esprit **Dukto R6**, en moderne, simple et léger. Un seul fichier Python, aucune donnée ne quitte votre réseau.

![version](https://img.shields.io/badge/version-v1.5-3478f6)

## Fonctionnalités

- **Découverte automatique** des machines exécutant LanDrop (broadcast UDP dirigé vers le réseau local uniquement)
- **Glisser-déposer** de fichiers *et* de dossiers entiers (tkinterdnd2, windnd en secours)
- Envoi de **texte** et du **presse-papiers** (le texte reçu est copié automatiquement)
- **Barre de progression** avec vitesse (Mo/s), volume et temps restant — **annulation** en un clic
- **Thème sombre** avec **couleur d'accent configurable** (7 prédéfinies + couleur libre)
- **Fenêtre épinglable** au premier plan (bouton 📌) pour glisser-déposer sans chercher la fenêtre
- **Icône dans la barre système** : fermez la fenêtre, LanDrop continue de tourner
- Transfert **TCP direct**, streaming 1 Mo, vitesses limitées uniquement par votre réseau
- Zéro compte, zéro configuration, zéro cloud

## Installation (Windows)

```
py -m pip install -r requirements.txt
pythonw app.py
```

Ou double-cliquez sur `install.bat`.

## Utilisation

1. Lancez LanDrop sur **deux** PC du même réseau (pas besoin de serveur).
2. Les machines apparaissent dans la liste. Sélectionnez le destinataire.
3. Glissez vos fichiers sur la fenêtre, ou tapez un texte et envoyez-le.

Les fichiers reçus atterrissent dans `Downloads\LanDrop`. Les préférences (couleur d'accent, épinglage) sont mémorisées dans `%APPDATA%\LanDrop\config.json`.

## Mise à jour (dépôt cloné avec git)

Double-cliquez sur `maj.bat`, ou :

```
git pull
py -m pip install -r requirements.txt
```

## Créer un .exe autonome (optionnel)

```
py -m pip install pyinstaller
py -m PyInstaller --onefile --noconsole --name LanDrop app.py
```

## Dépannage

- **Aucune machine détectée** : vérifiez que les deux PC sont sur le même réseau (pas d'« invité » WiFi) et que le pare-feu autorise Python sur les ports 5470 à 5490 (TCP/UDP).
- L'annonce réseau est un broadcast **dirigé** (ex. `192.168.1.255`) envoyé uniquement sur le réseau principal, toutes les 3 secondes : les cartes virtuelles (VirtualBox, WSL, VPN) ne sont pas inondées.
- **Glisser-déposer inactif** : le message de la barre d'état indique la cause exacte ; le bouton « Choisir des fichiers… » reste disponible en secours.
- Les transferts utilisent les ports TCP 5471 à 5490 et le port UDP 5470.

## Licence

MIT — voir [LICENSE](LICENSE).
