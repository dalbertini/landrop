# LanDrop

Transfert de fichiers et de texte sur le réseau local, esprit **Dukto R6**, en badge discret sans bordure. Un seul fichier Python, aucune donnée ne quitte votre réseau.

![version](https://img.shields.io/badge/version-v1.6-e74c3c)

## Le badge

Un petit plateau sombre à coins arrondis, semi-transparent, toujours au premier plan (optionnel), déplaçable à la souris, position mémorisée.

- **Diode** en haut à gauche : **rouge** = fenêtre au premier plan, **éteinte** sinon. Cliquez dessus pour basculer.
- **Chaque machine détectée = une tuile** : pastille colorée avec initiales, nom, adresse IP.
- **Glissez vos fichiers directement sur la tuile de la machine** destinataire. Dossiers entiers acceptés.
- **Clic droit sur une machine** : envoyer du texte, envoyer le presse-papiers.
- **Clic droit sur le plateau** : premier plan, transparence (+/−), dossier reçu, quitter.
- Texte reçu : copié automatiquement dans le presse-papiers.
- Fichiers reçus : `Downloads\LanDrop`. Notifications par la barre système.
- Aucune barre de progression, aucun bouton : le badge reste minimal.

## Découverte et transfert

- Découverte automatique par broadcast UDP **dirigé** (ex. `192.168.1.255`), 1 annonce / 3 s, uniquement sur le réseau principal — pas d'inondation des cartes virtuelles.
- Transfert TCP direct en streaming 1 Mo. Ports : UDP 5470, TCP 5471 à 5490.
- Zéro compte, zéro configuration, zéro cloud.

## Installation (Windows)

```
py -m pip install -r requirements.txt
pythonw app.py
```

Ou double-cliquez sur `install.bat`. Autorisez Python dans le pare-feu au premier lancement.

## Mise à jour (dépôt cloné avec git)

Double-cliquez sur `maj.bat`, ou `git pull` puis `py -m pip install -r requirements.txt`.

## Préférences

Mémorisées dans `%APPDATA%\LanDrop\config.json` : position du badge, transparence, état de la diode.

## Licence

MIT — voir [LICENSE](LICENSE).
