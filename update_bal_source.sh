#!/bin/bash

# Configuration des chemins et URL
FILE_NAME="adresses-france.csv.gz"
TARGET_DIR="/c/_ESILV/A5/Spark/bal-data-processor_2"
SOURCE_URL="https://adresse.data.gouv.fr/data/ban/adresses/latest/csv-bal/adresses-france.csv.gz"

echo "--- Début de la mise à jour de la source BAL ---"

# Se déplacer dans le répertoire de travail
cd "$TARGET_DIR" || { echo "Erreur : Impossible d'accéder au dossier $TARGET_DIR"; exit 1; }

# 1. Suppression de l'ancien fichier s'il existe
if [ -f "$FILE_NAME" ]; then
    echo "Suppression de l'ancienne version : $FILE_NAME"
    rm -f "$FILE_NAME"
else
    echo "Aucun fichier existant trouvé, passage au téléchargement."
fi

# 2. Téléchargement de la nouvelle version
echo "Téléchargement en cours depuis : $SOURCE_URL"
echo "Cela peut prendre quelques instants (env. 1.4 Go)..."

# curl options: 
# -L : suit les redirections
# -o : définit le nom du fichier de sortie
# -# : affiche une barre de progression simple
curl -L -o "$FILE_NAME" "$SOURCE_URL"

# 3. Vérification du succès
if [ $? -eq 0 ]; then
    FILE_SIZE=$(du -h "$FILE_NAME" | cut -f1)
    echo "------------------------------------------------"
    echo "SUCCÈS : Le fichier a été mis à jour avec succès."
    echo "Localisation : $TARGET_DIR/$FILE_NAME"
    echo "Taille du fichier : $FILE_SIZE"
    echo "------------------------------------------------"
else
    echo "ERREUR : Le téléchargement a échoué."
    exit 1
fi