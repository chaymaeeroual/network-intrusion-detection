# dashboard/app.py
"""Interface du projet complet de détection d'intrusions réseau.

Ce que l'interface vérifie réellement :
- les six tables PostgreSQL écrites par l'analyse batch Spark SQL (tâche B) ;
- la table intrusion_predictions si le streaming (tâche D) l'a remplie ;
- un éventuel fichier dashboard/ml_metrics.csv contenant les métriques
  réelles de la tâche C.

Kafka, HDFS et le modèle Spark ML sont décrits dans l'architecture, mais
cette interface ne prétend pas les contrôler en direct. Aucune donnée
fictive n'est créée ni affichée : les lignes de test dont event_id commence
par "fake-" sont exclues des prédictions.

Lancement depuis la racine du dépôt :
  pip install -r dashboard/requirements.txt
  streamlit run dashboard/app.py
"""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import streamlit as st
from sqlalchemy import inspect, text

from db import make_engine


# ------------------------------------------------------------------ contrats

# Colonnes exactes de batch/sql/init_postgres.sql (branche feature/task-b-batch).
BATCH_TABLES = {
    "batch_label_indicators": ["label", "flow_count", "percentage"],
    "batch_attack_types": ["attack_type", "flow_count"],
    "batch_protocol_indicators": ["protocol", "flow_count", "distinct_labels"],
    "batch_top_source_ports": ["port", "flow_count"],
    "batch_top_destination_ports": ["port", "flow_count"],
    "batch_feature_statistics": ["feature", "statistic", "value"],
}

# Schéma commun à main (infra/init.sql) et à D
# (infra/intrusion_predictions.sql). processed_at n'existe que sur main.
PREDICTION_REQUIRED = ["event_id", "event_ts", "actual_label", "prediction"]

# Noms produits par evaluate() dans le code de la tâche C.
ML_METRIC_COLUMNS = [
    "modele", "accuracy", "precision", "recall", "f1",
    "precision_attack", "recall_attack", "f1_attack",
]

DASHBOARD_DIR = Path(__file__).resolve().parent
AMBER = "#E3A13B"
RED = "#D95D4E"
GREEN = "#7FA36B"
IVORY = "#F0EADF"


# ------------------------------------------------------------------ lecture

def _schema(engine):
    inspector = inspect(engine)
    return {
        table: [column["name"] for column in inspector.get_columns(table)]
        for table in inspector.get_table_names()
    }


def read_batch(engine):
    """Lit les tables B présentes. Une table absente ne fait pas planter l'app."""
    schema = _schema(engine)
    data, issues = {}, []
    with engine.connect() as conn:
        for table, expected in BATCH_TABLES.items():
            if table not in schema:
                data[table] = pd.DataFrame(columns=expected)
                issues.append(f"{table} : table absente")
                continue
            missing = [c for c in expected if c not in schema[table]]
            if missing:
                data[table] = pd.DataFrame(columns=expected)
                issues.append(f"{table} : colonnes manquantes {', '.join(missing)}")
                continue
            # table et expected viennent uniquement de la liste blanche ci-dessus.
            sql = f"SELECT {', '.join(expected)} FROM {table}"
            data[table] = pd.read_sql(text(sql), conn)
    return data, issues


def read_predictions(engine, threshold=0.5, limit=5000):
    """Lit D si la table existe, avec ou sans processed_at.

    Retourne toujours un dictionnaire utilisable par l'interface :
    status = absent | schema | empty | ok.
    """
    schema = _schema(engine)
    if "intrusion_predictions" not in schema:
        return {"status": "absent", "recent": pd.DataFrame(), "summary": {}, "by_label": pd.DataFrame()}

    columns = schema["intrusion_predictions"]
    missing = [c for c in PREDICTION_REQUIRED if c not in columns]
    if missing:
        return {
            "status": "schema", "missing": missing,
            "recent": pd.DataFrame(), "summary": {}, "by_label": pd.DataFrame(),
        }

    has_processed_at = "processed_at" in columns
    time_column = "processed_at" if has_processed_at else "event_ts"
    selected = PREDICTION_REQUIRED + (["processed_at"] if has_processed_at else [])
    real_rows = "event_id NOT LIKE 'fake-%'"

    summary_sql = f"""
        SELECT COUNT(*) AS total,
               SUM(CASE WHEN prediction >= :t THEN 1 ELSE 0 END) AS pred_attack,
               SUM(CASE WHEN prediction >= :t AND actual_label IS NOT NULL
                         AND actual_label <> 'BENIGN' THEN 1 ELSE 0 END) AS tp,
               SUM(CASE WHEN prediction >= :t AND actual_label = 'BENIGN' THEN 1 ELSE 0 END) AS fp,
               SUM(CASE WHEN prediction < :t AND actual_label IS NOT NULL
                         AND actual_label <> 'BENIGN' THEN 1 ELSE 0 END) AS fn,
               SUM(CASE WHEN prediction < :t AND actual_label = 'BENIGN' THEN 1 ELSE 0 END) AS tn
        FROM intrusion_predictions WHERE {real_rows}
    """
    by_label_sql = f"""
        SELECT actual_label, COUNT(*) AS events,
               SUM(CASE WHEN prediction >= :t THEN 1 ELSE 0 END) AS flagged
        FROM intrusion_predictions
        WHERE {real_rows} AND actual_label IS NOT NULL
        GROUP BY actual_label ORDER BY events DESC
    """
    recent_sql = f"""
        SELECT {', '.join(selected)} FROM intrusion_predictions
        WHERE {real_rows} ORDER BY {time_column} DESC LIMIT :n
    """

    with engine.connect() as conn:
        row = pd.read_sql(text(summary_sql), conn, params={"t": threshold}).iloc[0]
        summary = {k: (int(row[k]) if pd.notna(row[k]) else 0) for k in row.index}
        if summary["total"] == 0:
            return {
                "status": "empty", "has_processed_at": has_processed_at,
                "recent": pd.DataFrame(), "summary": summary, "by_label": pd.DataFrame(),
            }
        by_label = pd.read_sql(text(by_label_sql), conn, params={"t": threshold})
        recent = pd.read_sql(text(recent_sql), conn, params={"n": int(limit)})

    return {
        "status": "ok", "has_processed_at": has_processed_at,
        "time_column": time_column, "recent": recent,
        "summary": summary, "by_label": by_label,
    }


def ml_metrics_path():
    configured = os.getenv("ML_METRICS_PATH")
    return Path(configured) if configured else DASHBOARD_DIR / "ml_metrics.csv"


def read_ml_metrics(path=None):
    """Métriques C optionnelles. Absentes = DataFrame vide, jamais de valeurs inventées."""
    path = Path(path) if path else ml_metrics_path()
    if not path.is_file():
        return pd.DataFrame(columns=ML_METRIC_COLUMNS), None
    frame = pd.read_csv(path)
    missing = [c for c in ML_METRIC_COLUMNS if c not in frame.columns]
    if missing:
        return pd.DataFrame(columns=ML_METRIC_COLUMNS), (
            "Colonnes manquantes dans ml_metrics.csv : " + ", ".join(missing)
        )
    return frame, None


def batch_kpis(data):
    labels = data.get("batch_label_indicators", pd.DataFrame())
    attacks = data.get("batch_attack_types", pd.DataFrame())
    if labels.empty:
        return {"total": 0, "benign": 0, "attack": 0, "attack_types": 0}
    total = int(labels["flow_count"].sum())
    benign = int(labels.loc[labels["label"] == "BENIGN", "flow_count"].sum())
    attack = int(attacks["flow_count"].sum()) if not attacks.empty else total - benign
    return {
        "total": total, "benign": benign, "attack": attack,
        "attack_types": int(len(attacks)),
    }


# ------------------------------------------------------------------ design

def apply_style():
    st.markdown(
        """
        <style>
        :root { --coal:#121110; --panel:#1C1A17; --panel2:#23201C; --line:#3A342C;
                --ivory:#F0EADF; --muted:#B8AFA1; --amber:#E3A13B; }
        .stApp { background: radial-gradient(900px 420px at 82% -10%, #2A2116 0%, #121110 58%);
                 color: var(--ivory); font-family: Inter, "Segoe UI", Arial, sans-serif; }
        [data-testid="stHeader"] { background: transparent; }
        [data-testid="stSidebar"] { background:#181613; border-right:1px solid var(--line); }
        .block-container { max-width: 1420px; padding-top: 2.2rem; padding-bottom: 3rem; }
        h1,h2,h3 { color:var(--ivory) !important; letter-spacing:-.025em; }
        h2 { font-size:1.55rem !important; margin-top:1.7rem !important; }
        h3 { font-size:1.08rem !important; }
        p, li, label, [data-testid="stCaptionContainer"] { color:var(--muted); }
        .eyebrow { color:var(--amber); font-size:.72rem; font-weight:700;
                   letter-spacing:.22em; text-transform:uppercase; margin-bottom:.65rem; }
        .hero { border-bottom:1px solid var(--line); padding:.4rem 0 1.5rem; margin-bottom:1.2rem; }
        .hero h1 { font-size:2.65rem; line-height:1.05; margin:0; max-width:850px; }
        .hero p { max-width:820px; font-size:1rem; line-height:1.65; margin:.85rem 0 0; }
        .pipeline { display:grid; grid-template-columns:repeat(5,1fr); gap:.65rem; margin:1rem 0 1.4rem; }
        .stage { background:linear-gradient(160deg,var(--panel2),var(--panel)); border:1px solid var(--line);
                 border-top:3px solid var(--amber); border-radius:6px; padding:1rem; min-height:150px; }
        .stage .code { color:var(--amber); font:700 .7rem ui-monospace,Consolas,monospace; letter-spacing:.16em; }
        .stage h3 { margin:.45rem 0 .4rem; }
        .stage p { font-size:.86rem; line-height:1.5; margin:0; }
        .stage code { color:#E9C98B; background:#14120F; padding:.08rem .25rem; border-radius:3px; }
        [data-testid="stMetric"] { background:var(--panel); border:1px solid var(--line);
                                    border-left:3px solid var(--amber); border-radius:6px; padding:1rem 1.05rem; }
        [data-testid="stMetricLabel"] { color:var(--muted); text-transform:uppercase;
                                        letter-spacing:.08em; font-size:.72rem; }
        [data-testid="stMetricValue"] { color:var(--ivory); font-weight:650; }
        [data-baseweb="tab-list"] { gap:1.4rem; border-bottom:1px solid var(--line); }
        [data-baseweb="tab"] { color:var(--muted); font-weight:600; padding:.7rem 0; }
        [aria-selected="true"][data-baseweb="tab"] { color:var(--amber) !important; }
        [data-testid="stDataFrame"] { border:1px solid var(--line); border-radius:6px; overflow:hidden; }
        [data-testid="stAlert"] { background:#211D18; border:1px solid var(--line); color:var(--ivory); }
        .stButton button { background:var(--amber); color:#171310; border:0; font-weight:700; }
        hr { border-color:var(--line); }
        @media (max-width: 1000px) { .pipeline { grid-template-columns:1fr 1fr; } .hero h1 { font-size:2rem; } }
        </style>
        """,
        unsafe_allow_html=True,
    )


def number(value):
    return f"{int(value):,}".replace(",", " ")


def pct(value):
    return "n/d" if value is None else f"{value:.1%}"


def ratio(a, b):
    return a / b if b else None


@st.cache_resource
def engine():
    return make_engine()


# ------------------------------------------------------------------ sections

def show_overview(batch, issues, predictions, metrics):
    st.markdown(
        """
        <div class="pipeline">
          <section class="stage"><div class="code">A · INGESTION</div><h3>Kafka, puis HDFS</h3>
          <p>Événements du topic <code>network-flows</code>, archivés en Parquet dans
          <code>/data/raw/stream</code> avec checkpoint.</p></section>
          <section class="stage"><div class="code">B · BATCH</div><h3>Spark SQL</h3>
          <p>Nettoyage de l'historique vers <code>/data/processed/flows_clean</code>,
          puis six tables d'indicateurs dans PostgreSQL.</p></section>
          <section class="stage"><div class="code">C · SPARK ML</div><h3>Modèle ids_v1</h3>
          <p>Baseline, régression logistique, Random Forest et GBT, tuning du meilleur
          modèle, 68 features, chemin <code>/data/models/ids_v1</code>.</p></section>
          <section class="stage"><div class="code">D · STREAMING</div><h3>Inférence continue</h3>
          <p>Structured Streaming lit Kafka, applique le PipelineModel et écrit
          <code>intrusion_predictions</code>.</p></section>
          <section class="stage"><div class="code">RESTITUTION</div><h3>PostgreSQL</h3>
          <p>Cette interface lit les résultats réellement présents dans la base et
          signale séparément ce qui n'y est pas encore.</p></section>
        </div>
        """,
        unsafe_allow_html=True,
    )

    present = sum(not frame.empty for frame in batch.values())
    if predictions["status"] == "ok":
        pred_state = f"{number(predictions['summary']['total'])} prédictions réelles lues"
    else:
        pred_state = {
            "empty": "table présente, aucune prédiction réelle",
            "absent": "table absente de PostgreSQL",
            "schema": "schéma différent du contrat documenté",
        }[predictions["status"]]
    state = pd.DataFrame([
        ["A — Kafka et archive HDFS", "Architecture et code du dépôt", "Non vérifié par cette interface"],
        ["B — Analyse batch", "Six tables PostgreSQL", f"{present} table(s) avec données sur 6"],
        ["C — Modèle Spark ML", "ids_v1, 68 features", "Métriques lues" if not metrics.empty else "Métriques en attente du fichier C"],
        ["D — Streaming", "intrusion_predictions", pred_state],
    ], columns=["Couche", "Contrat du projet", "Constat de l'interface"])
    st.subheader("État vérifiable maintenant")
    st.dataframe(state, width="stretch", hide_index=True)
    st.caption(
        "Un élément décrit dans l'architecture n'est pas présenté comme validé en direct "
        "tant que ses données ne sont pas lisibles ici."
    )
    if issues:
        st.warning("Tables batch à vérifier : " + " ; ".join(issues))


def show_batch(batch):
    kpis = batch_kpis(batch)
    if kpis["total"] == 0:
        st.info("Aucun indicateur batch réel n'est encore lisible dans PostgreSQL.")
        return

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Flux analysés", number(kpis["total"]))
    c2.metric("Trafic bénin", number(kpis["benign"]))
    c3.metric("Flux d'attaque", number(kpis["attack"]))
    c4.metric("Part d'attaques", pct(ratio(kpis["attack"], kpis["total"])),
              help=f"{kpis['attack_types']} type(s) d'attaque dans batch_attack_types.")

    labels = batch["batch_label_indicators"].sort_values("flow_count", ascending=False)
    attacks = batch["batch_attack_types"].sort_values("flow_count", ascending=False)
    left, right = st.columns(2)
    with left:
        st.subheader("Répartition des labels")
        st.bar_chart(labels.set_index("label")[["flow_count"]], color=AMBER)
        st.dataframe(labels.rename(columns={
            "label": "Label", "flow_count": "Flux", "percentage": "Pourcentage (%)"}),
            width="stretch", hide_index=True)
    with right:
        st.subheader("Types d'attaque")
        if attacks.empty:
            st.write("Aucun type d'attaque dans les indicateurs lus.")
        else:
            st.bar_chart(attacks.set_index("attack_type")[["flow_count"]], color=RED)
            st.dataframe(attacks.rename(columns={"attack_type": "Attaque", "flow_count": "Flux"}),
                         width="stretch", hide_index=True)

    protocols = batch["batch_protocol_indicators"].sort_values("flow_count", ascending=False)
    if not protocols.empty:
        st.subheader("Protocoles")
        chart = protocols.assign(protocol=protocols["protocol"].astype(str)).set_index("protocol")
        st.bar_chart(chart[["flow_count"]], color=AMBER)
        st.dataframe(protocols.rename(columns={
            "protocol": "Protocole", "flow_count": "Flux", "distinct_labels": "Labels distincts"}),
            width="stretch", hide_index=True)

    st.subheader("Ports les plus fréquents")
    source, destination = st.columns(2)
    for column, title, table in (
        (source, "Ports source", "batch_top_source_ports"),
        (destination, "Ports de destination", "batch_top_destination_ports"),
    ):
        with column:
            st.markdown(f"#### {title}")
            ports = batch[table].sort_values("flow_count", ascending=False).head(10)
            if ports.empty:
                st.write("Aucune donnée.")
            else:
                st.bar_chart(ports.assign(port=ports["port"].astype(str)).set_index("port")[["flow_count"]],
                             color=AMBER)
                st.dataframe(ports.rename(columns={"port": "Port", "flow_count": "Flux"}),
                             width="stretch", hide_index=True)

    stats = batch["batch_feature_statistics"]
    if not stats.empty:
        st.subheader("Statistiques des variables clés")
        wide = stats.pivot(index="feature", columns="statistic", values="value")
        order = [c for c in ("mean", "median", "std", "min", "max") if c in wide]
        st.dataframe(wide[order].rename(columns={
            "mean": "Moyenne", "median": "Médiane", "std": "Écart-type",
            "min": "Minimum", "max": "Maximum"}),
            width="stretch")
        st.caption("Valeurs calculées par Spark SQL sur le Parquet nettoyé, relues telles quelles.")


def show_ml(metrics, error):
    st.write(
        "Classification binaire BENIGN / ATTACK. Le code C compare une baseline "
        "majoritaire, une régression logistique, un Random Forest et un GBT, puis "
        "règle le meilleur modèle par validation croisée. Le PipelineModel attendu "
        "est `hdfs://namenode:9000/data/models/ids_v1`, avec 68 features."
    )
    if error:
        st.error(error)
        return
    if metrics.empty:
        st.info(
            "Métriques du modèle en attente du fichier de la tâche C. "
            "Le code actuel les affiche mais ne les enregistre pas dans une table "
            "ou un fichier lisible par le dashboard ; aucun chiffre n'est donc affiché."
        )
        st.caption(
            "Branchement prévu : dashboard/ml_metrics.csv avec les colonnes "
            + ", ".join(ML_METRIC_COLUMNS) + "."
        )
        return

    ordered = metrics.sort_values("f1_attack", ascending=False)
    best = ordered.iloc[0]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Meilleur F1 attaque", f"{best['f1_attack']:.3f}")
    c2.metric("Rappel attaque", pct(float(best["recall_attack"])))
    c3.metric("Précision attaque", pct(float(best["precision_attack"])))
    c4.metric("Modèles comparés", len(ordered))
    st.caption(f"Meilleure ligne du fichier C : {best['modele']}")
    st.bar_chart(ordered.set_index("modele")[["f1_attack"]], color=AMBER)
    st.dataframe(ordered, width="stretch", hide_index=True)


def show_streaming(predictions, threshold):
    if predictions["status"] in ("absent", "empty"):
        st.info(
            "Aucune prédiction streaming disponible. L'analyse batch reste consultable ; "
            "cette section se remplira automatiquement dès que D écrira de vraies lignes "
            "dans intrusion_predictions."
        )
        return
    if predictions["status"] == "schema":
        st.error(
            "intrusion_predictions ne suit pas le contrat documenté. Colonnes manquantes : "
            + ", ".join(predictions["missing"])
        )
        return

    s, recent = predictions["summary"], predictions["recent"].copy()
    time_column = predictions["time_column"]
    recent["event_ts"] = pd.to_datetime(recent["event_ts"], errors="coerce")
    if predictions["has_processed_at"]:
        recent["processed_at"] = pd.to_datetime(recent["processed_at"], errors="coerce")
    recent["is_attack"] = recent["prediction"] >= threshold

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Événements traités", number(s["total"]))
    c2.metric("Alertes", number(s["pred_attack"]))
    c3.metric("Rappel sur les attaques", pct(ratio(s["tp"], s["tp"] + s["fn"])))
    c4.metric("Précision des alertes", pct(ratio(s["tp"], s["tp"] + s["fp"])))
    if not predictions["has_processed_at"]:
        st.caption("Schéma D sans processed_at : les événements sont triés par event_ts, sans délai inventé.")

    timed = recent.dropna(subset=[time_column])
    if not timed.empty:
        st.subheader("Événements par minute")
        per_minute = (
            timed.assign(
                minute=timed[time_column].dt.floor("min"),
                classe=timed["is_attack"].map({True: "Attaque", False: "Normal"}),
            ).groupby(["minute", "classe"]).size().unstack(fill_value=0)
        )
        for name in ("Normal", "Attaque"):
            if name not in per_minute:
                per_minute[name] = 0
        st.bar_chart(per_minute[["Normal", "Attaque"]], color=[GREEN, RED])

    left, right = st.columns(2)
    with left:
        st.subheader("Prédiction contre vrai label")
        matrix = pd.DataFrame(
            [[s["tn"], s["fp"]], [s["fn"], s["tp"]]],
            index=["Réel : normal", "Réel : attaque"],
            columns=["Prédit : normal", "Prédit : attaque"],
        )
        st.dataframe(matrix, width="stretch")
        st.caption(f"Attaques manquées : {number(s['fn'])}. Fausses alertes : {number(s['fp'])}.")
    with right:
        st.subheader("Détection par type de trafic")
        by_label = predictions["by_label"].copy()
        if by_label.empty:
            st.write("Aucun vrai label renseigné.")
        else:
            by_label["% classés attaque"] = (
                by_label["flagged"] / by_label["events"] * 100
            ).round(1)
            st.dataframe(by_label.rename(columns={
                "actual_label": "Vrai label", "events": "Événements",
                "flagged": "Classés attaque"}), width="stretch", hide_index=True)

    st.subheader("Derniers événements traités")
    shown = recent.head(50).copy()
    shown["Décision"] = shown["is_attack"].map({True: "Alerte", False: "Normal"})
    columns = [time_column, "event_id", "actual_label", "prediction", "Décision"]
    st.dataframe(shown[columns].rename(columns={
        time_column: "Heure", "event_id": "Événement",
        "actual_label": "Vrai label", "prediction": "Prédiction"}),
        width="stretch", hide_index=True)


# ------------------------------------------------------------------ application

def main():
    st.set_page_config(page_title="Détection d'intrusions réseau", layout="wide")
    apply_style()
    st.markdown(
        """
        <div class="hero">
          <div class="eyebrow">CIC-IDS-2017 · Kafka · Spark · HDFS · PostgreSQL</div>
          <h1>Détection d'intrusions réseau</h1>
          <p>De l'événement Kafka à l'alerte : historique distribué, indicateurs Spark SQL,
          modèle Spark ML et inférence en continu, réunis dans une seule lecture du projet.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    with st.sidebar:
        st.header("Lecture des données")
        auto = st.toggle("Actualisation automatique", value=True)
        every = st.slider("Toutes les (secondes)", 2, 30, 10)
        window = st.number_input("Prédictions récentes analysées", 500, 100000, 5000, step=500)
        threshold = st.slider("Seuil d'alerte", 0.05, 0.95, 0.5, 0.05)
        if st.button("Actualiser maintenant", width="stretch"):
            st.rerun()
        st.caption("Lecture seule. Les lignes fictives fake-* sont exclues.")

    @st.fragment(run_every=f"{every}s" if auto else None)
    def content():
        metrics, metrics_error = read_ml_metrics()
        try:
            batch, issues = read_batch(engine())
            predictions = read_predictions(engine(), threshold, int(window))
            db_error = None
        except Exception as exc:
            batch = {t: pd.DataFrame(columns=c) for t, c in BATCH_TABLES.items()}
            issues = []
            predictions = {"status": "absent", "recent": pd.DataFrame(),
                           "summary": {}, "by_label": pd.DataFrame()}
            db_error = exc

        if db_error is not None:
            st.error(
                "PostgreSQL n'est pas lisible. Vérifie que nid_postgres tourne et que "
                "le fichier .env à la racine contient POSTGRES_PASSWORD."
            )
            detail = str(db_error).splitlines()[0] if str(db_error) else ""
            st.caption(f"Détail technique : {type(db_error).__name__} : {detail}")

        overview, batch_tab, ml_tab, streaming_tab = st.tabs(
            ["Vue d'ensemble", "Batch Spark SQL", "Modèle Spark ML", "Streaming"]
        )
        with overview:
            show_overview(batch, issues, predictions, metrics)
        with batch_tab:
            show_batch(batch)
        with ml_tab:
            show_ml(metrics, metrics_error)
        with streaming_tab:
            show_streaming(predictions, threshold)

    content()


if __name__ == "__main__":
    main()
