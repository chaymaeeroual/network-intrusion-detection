# scripts/split_dataset.py
"""Sépare CIC-IDS-2017 en historique (~90 %) et démo (~10 %), mélangés et stratifiés par label.

Lancement depuis la racine du dépôt :
  python scripts/split_dataset.py --input data/raw/MachineLearningCVE --output data/processed

Produit :
  data/processed/history/<un CSV par fichier d'origine>  -> envoyé dans Kafka puis archivé dans HDFS
  data/processed/demo.csv                                -> rejoué plus tard pour la démo du streaming
  data/processed/split_summary.csv                       -> lignes par label (historique / démo)
  docs/features.txt                                      -> colonnes envoyées dans "features" (contrat pour B, C, D)

La graine (--seed) est fixe : tous les membres obtiennent exactement le même découpage.
"""
import argparse
import os
import sys
from glob import glob

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(os.path.join(ROOT, "ingestion"))
from schema import COLS_TO_EXCLUDE  # noqa: E402


def read_clean(path):
    """Lit un CSV, nettoie les noms de colonnes et le label, retire les lignes vides."""
    df = pd.read_csv(path, low_memory=False, encoding_errors="replace")
    df.columns = df.columns.str.strip()
    df = df.dropna(subset=["Label"])
    df["Label"] = df["Label"].astype(str).str.replace("�", "-", regex=False)
    return df


def main():
    parser = argparse.ArgumentParser(description="Sépare le dataset en historique et démo")
    parser.add_argument("--input", required=True, help="Dossier contenant les CSV d'origine")
    parser.add_argument("--output", default="data/processed", help="Dossier de sortie")
    parser.add_argument("--demo-frac", type=float, default=0.10, help="Part réservée à la démo (0.10 = 10 %%)")
    parser.add_argument("--seed", type=int, default=42, help="Graine du tirage (même valeur pour tout le groupe)")
    args = parser.parse_args()

    files = sorted(glob(os.path.join(args.input, "*.csv")))
    if not files:
        sys.exit(f"Aucun fichier .csv dans : {args.input}")

    history_dir = os.path.join(args.output, "history")
    os.makedirs(history_dir, exist_ok=True)

    demo_parts, hist_counts, demo_counts = [], {}, {}
    columns = None

    for path in files:
        name = os.path.basename(path)
        df = read_clean(path)
        if columns is None:
            columns = list(df.columns)
        elif list(df.columns) != columns:
            print(f"ATTENTION : les colonnes de {name} diffèrent des autres fichiers.")

        # Démo : tirage stratifié par label (chaque type d'attaque est représenté)
        demo = df.groupby("Label", group_keys=False).sample(frac=args.demo_frac, random_state=args.seed)
        history = df.drop(demo.index).sample(frac=1, random_state=args.seed)  # mélangé

        history.to_csv(os.path.join(history_dir, name), index=False)
        demo_parts.append(demo)
        for label, n in history["Label"].value_counts().items():
            hist_counts[label] = hist_counts.get(label, 0) + int(n)
        for label, n in demo["Label"].value_counts().items():
            demo_counts[label] = demo_counts.get(label, 0) + int(n)
        print(f"{name}: {len(history)} lignes historique, {len(demo)} lignes démo")

    demo_all = pd.concat(demo_parts).sample(frac=1, random_state=args.seed)
    demo_all.to_csv(os.path.join(args.output, "demo.csv"), index=False)

    labels = sorted(set(hist_counts) | set(demo_counts))
    summary = pd.DataFrame(
        {
            "label": labels,
            "history": [hist_counts.get(lb, 0) for lb in labels],
            "demo": [demo_counts.get(lb, 0) for lb in labels],
        }
    )
    summary["total"] = summary["history"] + summary["demo"]
    summary = summary.sort_values("total", ascending=False)
    summary.to_csv(os.path.join(args.output, "split_summary.csv"), index=False)

    # Contrat des colonnes envoyées dans "features" (tout sauf identifiants et label)
    docs_dir = os.path.join(ROOT, "docs")
    os.makedirs(docs_dir, exist_ok=True)
    feature_cols = [c for c in columns if c not in COLS_TO_EXCLUDE]
    with open(os.path.join(docs_dir, "features.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(feature_cols) + "\n")

    total_h, total_d = summary["history"].sum(), summary["demo"].sum()
    print("\n=== Résumé par label ===")
    print(summary.to_string(index=False))
    print(f"\nHistorique : {total_h} lignes | Démo : {total_d} lignes | Total : {total_h + total_d}")
    print(f"Colonnes dans features : {len(feature_cols)} (liste dans docs/features.txt)")


if __name__ == "__main__":
    main()
