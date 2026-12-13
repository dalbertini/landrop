# LanDrop

![Badge LanDrop](badge.png)

Transfert de fichiers sur le réseau local, esprit **Dukto R6**, en badge discret sans bordure. Un seul fichier Python, aucune donnée ne quitte votre réseau.

![version](https://img.shields.io/badge/version-v1.7.6-e74c3c)

> LanDrop ne fait que des fichiers, et le fait bien. Pour le presse-papiers partagé entre PC, utilisez [Deskflow](https://github.com/deskflow/deskflow).

## Le badge

Un petit plateau sombre à coins arrondis, semi-transparent, déplaçable à la souris, position mémorisée.

- **Diode** en haut à gauche : **rouge** = fenêtre au premier plan, **éteinte** sinon. Cliquez dessus pour basculer.
- **Chaque machine détectée = une tuile** : pastille colorée avec initiales, nom, adresse IP.
- **Icône répertoire** à droite de chaque tuile : ouvre le dossier des fichiers reçus.
- **Glissez vos fichiers directement sur la tuile** de la machine destinataire. Dossiers entiers acceptés.
- **Transparence à la molette** de souris : cliquez sur le badge puis tournez la molette.
- **Clic droit** : premier plan, dossier reçu, journal, quitter.
- **Icône barre système** : « Afficher LanDrop » fait popper le badge au-dessus de tout, même diode éteinte.
- Fichiers reçus : `Downloads\LanDrop`. Notifications par la barre système.
- Journal de diagnostic : `%APPDATA%\LanDrop\landrop.log`.

## Découverte et transfert

- Découverte automatique par broadcast UDP **dirigé** (ex. `192.168.1.255`), 1 annonce / 3 s, uniquement sur le réseau principal — pas d'inondation des cartes virtuelles.
- Fonctionne avec **autant de PC que vous voulez** : chaque badge détecte et affiche toutes les machines LanDrop du réseau, transferts directs entre pairs.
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

## Crédits

Créé par **David Albertini**, développé en binôme avec **[Vibe](https://vibe.mistral.ai)** (Mistral AI) 🤖

## Licence

MIT — voir [LICENSE](LICENSE).
