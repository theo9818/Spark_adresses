#!/bin/bash


# Source le fichier de configuration (définit SPARK_JAR et la fonction spark_run avec la mémoire augmentée)
. ./setup.sh


echo "======================================================================"
echo "PHASE 1: INTÉGRATION QUOTIDIENNE"
echo "======================================================================"
for n in $(seq 0 49); do
    # Calcule la date
    day=$( date -d "2025-01-01 +${n} day" +%Y-%m-%d )
    
    # Le chemin d'accès au fichier mock généré par le script PowerShell
    CSV_FILE="file:///C:/_ESILV/A5/Spark/theo_PAROISSIN_homework/Data_test/dump-${day}"

    echo "--- Processing Day ${n}: ${day} ---"
    
    # Feature 1: Intégration quotidienne (Calcule le diff, sauvegarde bal_diff, et écrase bal_latest)
    ./run_daily_file_integration.sh ${day} ${CSV_FILE}

    # Feature 2: Rapport quotidien (Vérifie l'état final du jour J à partir de bal_latest)
    ./run_report.sh

done

echo "======================================================================"
echo "PHASE 2: TEST DE RÉTENTION ET RECONSTITUTION HISTORIQUE (Feature 3 & 4)"
echo "======================================================================"

# --- Test de la Feature 3: Recompute Dump at Date ---

# Reconstitution pour une date antérieure (2025-01-24), avant la suppression (retirée après Jour 29)
RECOMPUTE_DATE_A="2025-01-24"
RECOMPUTE_DIR_A="c:/temp/dumpA"
echo "Reconstitution du dump au ${RECOMPUTE_DATE_A} (Dump A)..."
./recompute_and_extract_dump_at_date.sh ${RECOMPUTE_DATE_A} ${RECOMPUTE_DIR_A}

# Reconstitution pour une date ultérieure (2025-02-10), après la suppression et les updates
RECOMPUTE_DATE_B="2025-02-10"
RECOMPUTE_DIR_B="c:/temp/dumpB"
echo "Reconstitution du dump au ${RECOMPUTE_DATE_B} (Dump B)..."
./recompute_and_extract_dump_at_date.sh ${RECOMPUTE_DATE_B} ${RECOMPUTE_DIR_B}

# --- Test de la Feature 4: Compute Diff between files ---

echo "Calcul du DIFF entre le Dump A (2025-01-24) et le Dump B (2025-02-10)..."
# Le résultat doit montrer les suppressions (DELETE) et les mises à jour (UPDATE) qui ont eu lieu entre ces deux dates.
./compute_diff_between_files.sh ${RECOMPUTE_DIR_A} ${RECOMPUTE_DIR_B}

echo "======================================================================"
echo "SUITE DE TESTS COMPLÈTE."
echo "Vérifiez que bal.db/bal_diff contient 50 dossiers partitionnés."
echo "======================================================================"