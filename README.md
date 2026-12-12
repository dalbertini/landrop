# LanDrop

Transfert de fichiers et de texte sur le réseau local, esprit **Dukto R6**, en
moderne, simple et léger. Un seul fichier Python, aucune donnée ne quitte
votre réseau.

## Fonctionnalités

- **Découverte automatique** des machines exécutant LanDrop (broadcast UDP dirigé vers le réseau local uniquement)
- **Glisser-déposer** de fichiers *et* de dossiers entiers
- Envoi de **texte** et du **presse-papiers** (le texte reçu est copié automatiquement)
- **Icône dans la barre système** : fermez la fenêtre, LanDrop continue de tourner
- Transfert **TCP direct**, streaming 1 Mo, vitesses limitées uniquement par votre réseau
- Zéro compte, zéro configuration, zéro cloud

## Installation (Windows)

```
py -m pip install -r requirements.txt
pythonw app.py
```

Recommandé : le lancer au démarrage via un raccourci vers `pythonw app.py`
dans `shell:startup`.

## Utilisation

1. Lancez LanDrop sur **deux** PC du même réseau (pas besoin de serveur).
2. Les machines apparaissent dans la liste. Sélectionnez le destinataire.
3. Glissez vos fichiers sur la fenêtre, ou tapez un texte et envoyez-le.

Les fichiers reçus atterrissent dans `Downloads\LanDrop`.

## Créer un .exe autonome (optionnel)

```
py -m pip install pyinstaller
py -m PyInstaller --onefile --noconsole --name LanDrop app.py
```

## Dépannage

- **Aucune machine détectée** : vérifiez que les deux PC sont sur le même
  réseau (pas d'« invité » WiFi) et que le pare-feu autorise Python sur les
  ports 5470 à 5490 (TCP/UDP).
- Depuis la v1.1, l'annonce réseau est un broadcast **dirigé** (ex. `192.168.1.255`)
  envoyé uniquement sur le réseau principal, toutes les 3 secondes : les
  cartes virtuelles (VirtualBox, WSL, VPN) ne sont plus inondées et les
  routeurs sensibles ne sont plus perturbés.
- Les transferts utilisent les ports TCP 5471 à 5490 et le port UDP 5470.

## Licence

MIT — voir [LICENSE](LICENSE).
