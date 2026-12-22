#!/usr/bin/env python3
"""
Vérifie le Jalon 1 : ré-exécute les notebooks 01, 02 et 03 et contrôle les résultats.

    docker compose exec jupyter python3 verifier_jalon1.py
    docker compose exec jupyter python3 verifier_jalon1.py --notebooks 02 03

Les notebooks sont mis à jour avec leurs nouvelles sorties (même en cas d'échec).
"""
import argparse
import json
import os
import subprocess
import sys
import urllib.request
from pathlib import Path

import nbformat
from nbclient import NotebookClient

ICI = Path(__file__).resolve().parent
MASTER_UI = os.environ.get("SPARK_MASTER_UI", "http://spark-master:8080")

# Textes qui doivent apparaître dans les sorties (données déterministes, graine 42)
ATTENDUS = {
    "01": [("Spark 3.5.3", "3.5.3"),
           ("4 cœurs disponibles", "Cœurs disponibles     : 4"),
           ("2 executors", "Executors enregistrés : 2"),
           ("bucket lake accessible", "Bucket lake accessible : True"),
           ("topic trips à 3 partitions", "Partitions du topic trips : [0, 1, 2]")],
    "02": [("4 cœurs disponibles", "cœurs 4"),
           ("50 000 événements lus", "50,000"),
           ("15 244 trajets terminés", "15,244"),
           ("CA Casablanca 89 057,95 MAD", "89,057.95"),
           ("top 5 : S-RAK-005 en tête", "S-RAK-005"),
           ("S-CAS-110 sans aucune arrivée", "départs= 156  arrivées=   0"),
           ("lineage avec shuffle", "ShuffledRDD")],
    "03": [("4 cœurs disponibles", "cœurs 4"),
           ("DataFrame et SQL identiques", "résultats identiques"),
           ("trip_band : UDF = when/otherwise", "Mêmes résultats"),
           ("48 999 événements dans Silver", "Silver relu : 48,999 lignes"),
           ("BroadcastHashJoin dans explain(True)", "BroadcastHashJoin"),
           ("SortMergeJoin en comparaison", "SortMergeJoin [start_station")],
}


def ligne(ok, texte):
    print(f"  {'OK    ' if ok else 'ECHEC '} {texte}", flush=True)
    return ok


def verifier_cluster():
    print("Cluster Spark")
    try:
        with urllib.request.urlopen(f"{MASTER_UI}/json/", timeout=10) as r:
            etat = json.load(r)
    except OSError as e:
        return ligne(False, f"Spark Master injoignable ({e})")
    actifs = [w for w in etat["workers"] if w["state"] == "ALIVE"]
    ok = ligne(len(actifs) == 2, f"{len(actifs)} Worker(s) ALIVE")
    apps = [a["name"] for a in etat["activeapps"]]
    return ligne(not apps, "aucune autre application en cours" if not apps else
                 f"applications en cours : {apps} -> fermer ces notebooks (Shut Down Kernel)") and ok


def texte_sorties(nb):
    morceaux = []
    for cell in nb.cells:
        for o in cell.get("outputs", []):
            morceaux.append(o.get("text", "") or o.get("data", {}).get("text/plain", ""))
    return "\n".join(morceaux)


def verifier_notebook(num):
    chemin = next((ICI / "notebooks").glob(f"{num}_*.ipynb"))
    print(f"\n{chemin.name} (exécution en cours...)", flush=True)
    nb = nbformat.read(chemin, as_version=4)
    ok = True
    try:
        NotebookClient(nb, timeout=600, kernel_name="python3",
                       resources={"metadata": {"path": str(chemin.parent)}}).execute(
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)   # masque les journaux Spark
        ligne(True, "toutes les cellules s'exécutent sans erreur")
    except Exception as e:                      # erreur dans une cellule ou délai dépassé
        ok = ligne(False, f"exécution interrompue : {str(e).strip()[-600:]}")
    nbformat.write(nb, chemin)
    sorties = texte_sorties(nb)
    for libelle, attendu in ATTENDUS[num]:
        ok = ligne(attendu in sorties, libelle) and ok
    return ok


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--notebooks", nargs="+", choices=sorted(ATTENDUS), default=sorted(ATTENDUS))
    args = ap.parse_args()
    if not verifier_cluster():
        sys.exit("\nCluster non prêt : corriger les points ci-dessus puis relancer.")
    resultats = {n: verifier_notebook(n) for n in args.notebooks}
    print("\nBilan : " + " | ".join(f"notebook {n} {'OK' if r else 'ECHEC'}" for n, r in resultats.items()))
    sys.exit(0 if all(resultats.values()) else 1)


if __name__ == "__main__":
    main()
