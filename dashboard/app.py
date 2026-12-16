# dashboard/app.py
"""Tableau de bord Streamlit : détection d'intrusions réseau en temps réel.

Lecture seule sur PostgreSQL (tables intrusion_predictions et batch_indicators).

Lancement depuis la racine du dépôt, cluster Docker démarré :
  pip install -r dashboard/requirements.txt
  streamlit run dashboard/app.py

Avant que le job d'inférence (D) écrive de vraies prédictions, on peut tester avec des données fictives :
  python dashboard/seed_fake_data.py --count 3000 --minutes 30
"""
import pandas as pd
import streamlit as st
from sqlalchemy import text

from db import make_engine

st.set_page_config(page_title="Détection d'intrusions réseau", layout="wide")

# ---------------------------------------------------------------- requêtes (SQL portable)

SUMMARY_SQL = """
SELECT COUNT(*) AS total,
       SUM(CASE WHEN prediction >= :t THEN 1 ELSE 0 END) AS pred_attack,
       SUM(CASE WHEN prediction >= :t AND actual_label <> 'BENIGN' THEN 1 ELSE 0 END) AS tp,
       SUM(CASE WHEN prediction >= :t AND actual_label = 'BENIGN' THEN 1 ELSE 0 END) AS fp,
       SUM(CASE WHEN prediction < :t AND actual_label <> 'BENIGN' THEN 1 ELSE 0 END) AS fn,
       SUM(CASE WHEN prediction < :t AND actual_label = 'BENIGN' THEN 1 ELSE 0 END) AS tn
FROM intrusion_predictions
"""

BY_LABEL_SQL = """
SELECT actual_label,
       COUNT(*) AS events,
       SUM(CASE WHEN prediction >= :t THEN 1 ELSE 0 END) AS flagged
FROM intrusion_predictions
GROUP BY actual_label
ORDER BY events DESC
"""

RECENT_SQL = """
SELECT event_id, event_ts, actual_label, prediction, processed_at
FROM intrusion_predictions
ORDER BY processed_at DESC
LIMIT :n
"""

BATCH_SQL = """
SELECT indicator_name, indicator_value, updated_at
FROM batch_indicators
ORDER BY updated_at DESC, id DESC
LIMIT 200
"""


@st.cache_resource
def engine():
    return make_engine()


def query(sql, **params):
    with engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)


def safe_ratio(a, b):
    return a / b if b else None


def pct(x):
    return "n/d" if x is None else f"{x:.1%}"


# ---------------------------------------------------------------- réglages

st.title("Détection d'intrusions réseau : tableau de bord")

with st.sidebar:
    st.header("Réglages")
    auto = st.toggle("Actualisation automatique", value=True)
    every = st.slider("Toutes les (secondes)", 2, 30, 5)
    window = st.number_input("Événements récents analysés", 500, 100000, 5000, step=500)
    threshold = st.slider("Seuil de décision (prédiction ≥ seuil = attaque)", 0.05, 0.95, 0.5, 0.05)
    alert_pct = st.slider("Alerte si plus de x % d'attaques sur la dernière minute", 1, 100, 30)
    st.caption("Toutes les heures sont en UTC.")


@st.fragment(run_every=f"{every}s" if auto else None)
def live():
    try:
        summary = query(SUMMARY_SQL, t=threshold).iloc[0]
        by_label = query(BY_LABEL_SQL, t=threshold)
        recent = query(RECENT_SQL, n=int(window))
    except Exception as exc:  # connexion refusée, table absente, mauvais mot de passe...
        st.error(
            "Impossible de lire PostgreSQL. Vérifie que le conteneur nid_postgres tourne "
            "(docker compose ps) et que .env contient POSTGRES_PASSWORD."
        )
        st.caption(f"Détail technique : {type(exc).__name__} : {str(exc).splitlines()[0] if str(exc) else ''}")
        return

    s = {k: (int(summary[k]) if pd.notna(summary[k]) else 0) for k in summary.index}
    if s["total"] == 0:
        st.info(
            "Aucune prédiction dans la base pour l'instant. Le job d'inférence (rôle D) n'a encore rien écrit. "
            "Pour tester le dashboard : python dashboard/seed_fake_data.py"
        )
        return

    recent["event_ts"] = pd.to_datetime(recent["event_ts"])
    recent["processed_at"] = pd.to_datetime(recent["processed_at"])
    recent["is_attack"] = recent["prediction"] >= threshold
    recent["delay_s"] = (recent["processed_at"] - recent["event_ts"]).dt.total_seconds()

    latest = recent["processed_at"].max()
    last_minute = recent[recent["processed_at"] >= latest - pd.Timedelta(seconds=60)]
    share = float(last_minute["is_attack"].mean()) if len(last_minute) else 0.0

    # ---- alerte
    if len(last_minute) and share * 100 > alert_pct:
        st.error(
            f"ALERTE : {share:.0%} des {len(last_minute)} derniers événements "
            f"(dernière minute) sont classés attaque."
        )
    else:
        st.success(f"Trafic dans la normale sur la dernière minute ({share:.0%} d'attaques, seuil d'alerte {alert_pct} %).")
    st.caption(f"Dernière prédiction écrite : {latest:%Y-%m-%d %H:%M:%S} UTC")

    # ---- indicateurs clés
    recall = safe_ratio(s["tp"], s["tp"] + s["fn"])
    precision = safe_ratio(s["tp"], s["tp"] + s["fp"])
    delays = recent["delay_s"].dropna()
    delays_ok = delays[delays >= 0]

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Événements traités", f"{s['total']:,}".replace(",", " "))
    c2.metric("Alertes (classés attaque)", f"{s['pred_attack']:,}".replace(",", " "))
    c3.metric("Ratio d'attaques", pct(safe_ratio(s["pred_attack"], s["total"])))
    c4.metric("Rappel sur les attaques", pct(recall), help="Attaques détectées / attaques réelles. Métrique clé en détection d'intrusion.")
    c5.metric("Délai médian de traitement", f"{delays_ok.median():.1f} s" if len(delays_ok) else "n/d",
              help="Heure d'écriture en base moins heure d'envoi de l'événement.")
    if len(delays) and (delays < 0).any():
        st.warning(
            "Des délais négatifs ont été détectés : vérifie que event_ts est bien en UTC "
            "(producer.py) et que la base est en UTC."
        )

    # ---- événements par minute
    st.subheader("Événements par minute")
    per_min = (
        recent.assign(
            minute=recent["processed_at"].dt.floor("min"),
            classe=recent["is_attack"].map({True: "Attaque", False: "Normal"}),
        )
        .groupby(["minute", "classe"])
        .size()
        .unstack(fill_value=0)
    )
    for col in ("Normal", "Attaque"):
        if col not in per_min:
            per_min[col] = 0
    st.bar_chart(per_min[["Normal", "Attaque"]], color=["#4c78a8", "#e45756"])
    st.caption(f"Calculé sur les {len(recent):,} prédictions les plus récentes.".replace(",", " "))

    # ---- qualité de la détection
    left, right = st.columns(2)
    with left:
        st.subheader("Prédiction contre vrai label")
        matrix = pd.DataFrame(
            [[s["tn"], s["fp"]], [s["fn"], s["tp"]]],
            index=["Réel : normal", "Réel : attaque"],
            columns=["Prédit : normal", "Prédit : attaque"],
        )
        st.dataframe(matrix, width="stretch")
        st.caption(
            f"Précision : {pct(precision)}. Faux négatifs (attaques manquées) : {s['fn']}. "
            f"Faux positifs (fausses alertes) : {s['fp']}."
        )
    with right:
        st.subheader("Détection par type de trafic")
        types = by_label.rename(columns={"actual_label": "Vrai label", "events": "Événements", "flagged": "Classés attaque"})
        types["% classés attaque"] = (types["Classés attaque"] / types["Événements"] * 100).round(1)
        st.dataframe(types, width="stretch", hide_index=True)
        st.caption("Pour BENIGN, un pourcentage bas est le bon résultat ; pour une attaque, un pourcentage haut.")

    # ---- derniers événements
    st.subheader("Dernières alertes")
    alerts = recent[recent["is_attack"]].head(20)
    if alerts.empty:
        st.write("Aucune alerte dans les événements récents.")
    else:
        st.dataframe(
            alerts[["processed_at", "event_id", "actual_label", "prediction"]].rename(
                columns={"processed_at": "Traité à (UTC)", "event_id": "Événement", "actual_label": "Vrai label", "prediction": "Prédiction"}
            ),
            width="stretch",
            hide_index=True,
        )

    st.subheader("Derniers événements traités")
    last = recent.head(50).copy()
    last["Décision"] = last["is_attack"].map({True: "Alerte", False: "Normal"})
    st.dataframe(
        last[["processed_at", "event_id", "actual_label", "prediction", "Décision", "delay_s"]].rename(
            columns={"processed_at": "Traité à (UTC)", "event_id": "Événement", "actual_label": "Vrai label",
                     "prediction": "Prédiction", "delay_s": "Délai (s)"}
        ),
        width="stretch",
        hide_index=True,
    )

    # ---- indicateurs batch (écrits par B)
    with st.expander("Indicateurs de l'analyse batch (Spark SQL)"):
        try:
            batch = query(BATCH_SQL).drop_duplicates("indicator_name")
        except Exception:
            batch = pd.DataFrame()
        if batch.empty:
            st.write("Pas encore d'indicateurs batch dans la base (ils sont écrits par le rôle B).")
        else:
            st.dataframe(
                batch.rename(columns={"indicator_name": "Indicateur", "indicator_value": "Valeur", "updated_at": "Mis à jour"}),
                width="stretch",
                hide_index=True,
            )


live()
