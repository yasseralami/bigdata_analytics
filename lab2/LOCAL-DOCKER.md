# Lab 2 en local avec Docker

Solution de secours si votre Codespace ne fonctionne pas. Essayez d'abord, dans le Codespace, la palette de commandes puis « Codespaces: Rebuild Container ». L'énoncé, les scripts et les résultats attendus restent les mêmes.

**À faire chez vous, avant la séance** : l'image (1,6 Go), les bibliothèques et les données sont longues à télécharger.

## Ce qu'il faut

- Un PC avec **16 Go de mémoire** (conseillé), 10 Go de disque libre et Git.
- [Docker Desktop](https://docs.docker.com/desktop/), installé et démarré.
- Le lab a été testé avec 4 cœurs et 8 Go **pour Docker**. Sous Windows (WSL 2), Docker reçoit par défaut la moitié de la mémoire du PC.

Cette fiche a été testée sous Linux avec Docker Desktop, pas sous Windows ni sous macOS. Si une commande échoue, envoyez à l'enseignant la commande et son message d'erreur.

## 1. Préparer (une seule fois)

Sous Windows, utilisez **PowerShell**. Récupérez le dépôt du cours :

```
git clone https://github.com/yasseralami/bigdata_analytics.git
cd bigdata_analytics
```

Vérifiez Docker : la commande affiche le nombre de cœurs, puis la mémoire en octets (8 Go : environ 8 milliards).

```
docker info --format '{{.NCPU}} {{.MemTotal}}'
```

Créez le conteneur, **depuis le dossier `bigdata_analytics`**, puis ajoutez Java, nécessaire à la partie 2 :

```
docker run -d --name lab2 -v "${PWD}:/depot" -w /depot mcr.microsoft.com/devcontainers/python:3.12 sleep infinity
docker exec lab2 bash -c "apt-get update && apt-get install -y default-jre-headless"
```

## 2. Travailler

Ouvrez un terminal dans le conteneur :

```
docker exec -it lab2 bash
```

Vous êtes dans `/depot`, la racine du dépôt. Suivez l'énoncé à partir de la section 0 : **toutes ses commandes se lancent dans ce terminal**. Elle commence par vérifier Java, installer les bibliothèques et préparer les données :

```
java -version
pip install -r lab2/requirements.txt
python lab2/preparer_m5.py
```

Créez et modifiez les scripts sur votre PC, avec votre éditeur, dans le dossier `lab2/` : le conteneur voit les mêmes fichiers.

## 3. S'arrêter et reprendre

| Action | Commande, dans un terminal du PC |
|---|---|
| S'arrêter | `docker stop lab2` |
| Reprendre | `docker start lab2`, puis `docker exec -it lab2 bash` |
| Tout supprimer, après l'envoi des deux parties | `docker rm -f lab2` |

Vos scripts et vos données restent dans `lab2/`, sur votre PC, même si le conteneur est supprimé. Ne supprimez pas `lab2/donnees/` avant la fin de la partie 2, et n'ajoutez ces données à aucun dépôt.

## 4. Continuer un travail commencé dans le Codespace

Si le Codespace s'ouvre encore, téléchargez vos scripts `lab2/*.py` (clic droit, « Download ») et placez-les dans `lab2/` sur votre PC. Pour commencer directement la partie 2, prenez aussi `lab2/donnees/previsions_partie1.parquet`, à placer dans `lab2/donnees/` après la préparation des données.

## 5. En cas de problème

| Message ou symptôme | Que faire |
|---|---|
| `Cannot connect to the Docker daemon` | Démarrez Docker Desktop, attendez qu'il soit prêt, recommencez |
| `The container name "/lab2" is already in use` | Le conteneur existe déjà : `docker start lab2` |
| `No such file or directory: 'lab2/requirements.txt'` | Le conteneur a été créé depuis un autre dossier : `docker rm -f lab2`, placez-vous dans `bigdata_analytics`, recréez-le |
| `Killed`, ou un script qui s'arrête sans message | Mémoire insuffisante : fermez les autres applications, puis augmentez la mémoire de Docker |
| `java: command not found` | Relancez la commande `apt-get` de la section 1 |
