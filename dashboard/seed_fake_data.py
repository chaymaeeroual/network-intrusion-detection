# dashboard/seed_fake_data.py
"""Remplit PostgreSQL avec de FAUSSES prédictions pour tester le dashboard avant le vrai modèle.

  python dashboard/seed_fake_data.py --count 3000 --minutes 30
  python dashboard/seed_fake_data.py --clear        # supprime uniquement les lignes fictives

Les lignes fictives ont un event_id qui commence par "fake-" et les indicateurs batch fictifs un nom
qui commence par "[fake]" : --clear ne touche à rien d'autre. Ne jamais citer ces chiffres dans le rapport.
"""
import argparse
import random
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

from db import make_engine

ATTACKS = ["DDoS", "PortScan", "DoS Hulk", "Bot", "Web Attack - Brute Force"]
FMT = "%Y-%m-%d %H:%M:%S"


def main():
    parser = argparse.ArgumentParser(description="Données fictives pour le dashboard")
    parser.add_argument("--count", type=int, default=3000, help="Nombre de prédictions fictives")
    parser.add_argument("--minutes", type=int, default=30, help="Étalement sur les N dernières minutes")
    parser.add_argument("--attack-rate", type=float, default=0.15, help="Part d'attaques réelles")
    parser.add_argument("--clear", action="store_true", help="Supprime les données fictives et quitte")
    args = parser.parse_args()

    engine = make_engine()
    with engine.begin() as conn:
        if args.clear:
            n1 = conn.execute(text("DELETE FROM intrusion_predictions WHERE event_id LIKE 'fake-%'")).rowcount
            n2 = conn.execute(text("DELETE FROM batch_indicators WHERE indicator_name LIKE '[fake]%'")).rowcount
            print(f"Supprimé : {n1} prédictions fictives, {n2} indicateurs fictifs.")
            return

        rng = random.Random(7)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        rows = []
        for _ in range(args.count):
            attack = rng.random() < args.attack_rate
            label = rng.choice(ATTACKS) if attack else "BENIGN"
            # modèle fictif : rappel ~95 %, fausses alertes ~1 %
            predicted_attack = (rng.random() < 0.95) if attack else (rng.random() < 0.01)
            processed = now - timedelta(seconds=rng.uniform(0, args.minutes * 60))
            sent = processed - timedelta(seconds=rng.uniform(0.5, 6))
            rows.append(
                {
                    "id": f"fake-{uuid.uuid4()}",
                    "ts": sent.strftime(FMT),
                    "lab": label,
                    "pred": 1.0 if predicted_attack else 0.0,
                    "proc": processed.strftime(FMT),
                }
            )
        conn.execute(
            text(
                "INSERT INTO intrusion_predictions (event_id, event_ts, actual_label, prediction, processed_at) "
                "VALUES (:id, :ts, :lab, :pred, :proc)"
            ),
            rows,
        )
        conn.execute(
            text("INSERT INTO batch_indicators (indicator_name, indicator_value) VALUES (:n, :v)"),
            [
                {"n": "[fake] Événements dans l'historique", "v": "2 500 000"},
                {"n": "[fake] Part d'attaques", "v": "19 %"},
                {"n": "[fake] Port de destination le plus fréquent", "v": "80"},
            ],
        )
        print(f"Inséré : {args.count} prédictions fictives et 3 indicateurs fictifs.")
        print("Pour les supprimer : python dashboard/seed_fake_data.py --clear")


if __name__ == "__main__":
    main()
