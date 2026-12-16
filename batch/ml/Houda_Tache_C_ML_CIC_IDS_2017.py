# ================================================================
# Tache C - Machine Learning : classification BENIGN / ATTACK
# Script genere automatiquement depuis le notebook
# Houda_Tache_C_ML_CIC_IDS_2017.ipynb (46 cellules, TP2 adapte CIC-IDS-2017)
# Usage : spark-submit --master spark://spark-master:7077 ce_fichier.py
# (spark-submit regle lui-meme le chemin PySpark : pas besoin de PYTHONPATH,
#  pas besoin de Jupyter dans le conteneur.)
# ================================================================

# ---------------- Cellule de code 1 ----------------
# EXPLICATION SIMPLE : ici tu écris les réglages (où est ton fichier, où sauver le modèle).
# POURQUOI : si un chemin change, tu modifies UNE seule cellule au lieu de tout le notebook.
# ===== CONFIG TÂCHE C =====
# Chemin du dataset CIC-IDS-2017. Ordre de préférence : HDFS du projet, sinon fichier local monté dans /work
DATA_PATH = "hdfs://namenode:9000/data/csv/*.csv"   # <-- adapte le nom exact de TON fichier CIC si besoin
# Exemple local (si le CSV est dans le dossier monté) :
# DATA_PATH = "/work/MachineLearningCVE.csv"
LABEL_COL_RAW = "Label"          # colonne d'origine de CIC-IDS-2017 : BENIGN / noms d'attaques
MODEL_PATH = "hdfs://namenode:9000/data/models/ids_v1"  # livrable C : PipelineModel versionné pour D (streaming)
SAMPLE_FRACTION = 1.0            # 1.0 = 100% pour le vrai run ; mets 0.1 seulement pour un test rapide
SEED = 42

# ---------------- Cellule de code 2 ----------------
# EXPLICATION SIMPLE : on allume Spark et on le branche sur le cluster Docker du projet.
# POURQUOI : sans SparkSession, aucune cellule suivante ne peut travailler.
# CE QUE TU DOIS VOIR : une ligne 'Spark : 3.5.x | master : spark://spark-master:7077'.
from pyspark.sql import SparkSession
spark = (SparkSession.builder
         .appName("TacheC-ML-CIC-IDS-2017")
         .master("spark://spark-master:7077")  # cluster Docker du repo ; en test local seul : "local[2]"
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
print("Spark :", spark.version, "| master :", spark.sparkContext.master)

# ---------------- Cellule de code 3 ----------------
# EXPLICATION SIMPLE : Spark lit ton gros fichier CSV CIC-IDS-2017, sans Pandas (fichier trop gros pour la RAM d'un seul PC).
# POURQUOI : c'est la matière première du modèle. On nettoie les noms de colonnes car CIC met des espaces dedans.
df_raw = (spark.read.option("header", True).option("inferSchema", True)
          .csv(DATA_PATH))
# CIC-IDS-2017 a des espaces dans les noms de colonnes : on les nettoie une fois pour toutes
df = df_raw.toDF(*[c.strip() for c in df_raw.columns])
print("Lignes :", df.count(), "| Colonnes :", len(df.columns))
df.printSchema()
df.show(5, truncate=False)

# ---------------- Cellule de code 4 ----------------
# EXPLICATION SIMPLE : on compte combien de lignes BENIGN et combien d'attaques.
# POURQUOI : pour vérifier que le fichier est le bon et voir si les classes sont déséquilibrées.
# Audit cible : distribution BENIGN / attaques
df.groupBy(LABEL_COL_RAW).count().orderBy("count", ascending=False).show(truncate=False)

# ---------------- Cellule de code 5 ----------------
# EXPLICATION SIMPLE : on crée la réponse à prédire (0/1) et on enlève les colonnes qui 'trichent' (IP, identifiant, heure).
# POURQUOI : un modèle qui utilise l'IP apprend par cœur, il ne détectera pas une nouvelle attaque.
from pyspark.sql import functions as F
LEAKAGE_COLS = ["Flow ID", "Source IP", "Src IP", "Destination IP", "Dst IP",
                "Timestamp", "Source Port", "Src Port"]
cols_to_drop = [c for c in LEAKAGE_COLS if c in df.columns]
print("Colonnes exclues (leakage/identifiants) :", cols_to_drop)

# CORRECTIF 2026-11-26 : Spark ne distingue pas les majuscules dans les noms de colonnes.
# "label" (la nouvelle colonne 0/1) et "Label" (la colonne d'origine) sont donc la MEME
# colonne pour Spark : supprimer "Label" supprimait aussi le nouveau "label".
# On renomme donc d'abord la colonne d'origine, puis on cree "label", puis on la supprime.
df = df.withColumnRenamed(LABEL_COL_RAW, "Label_texte_original")
df = df.withColumn("label", F.when(F.upper(F.trim(F.col("Label_texte_original"))) == "BENIGN", 0.0).otherwise(1.0))
df = df.drop(*cols_to_drop, "Label_texte_original")
df.groupBy("label").count().show()  # 0 = BENIGN, 1 = ATTACK

# ---------------- Cellule de code 6 ----------------
# EXPLICATION SIMPLE : on enlève les doublons, les valeurs infinies et les manquantes.
# POURQUOI : dans CIC, certaines colonnes valent Infinity ; un modèle ne peut pas calculer avec Infinity.
# Doublons
before = df.count()
df = df.dropDuplicates()
print("Doublons supprimés :", before - df.count())

# Garder uniquement les colonnes numériques comme features
feature_cols = [c for c, t in df.dtypes if c != "label" and t in ("int", "bigint", "double", "float", "long")]
print("Features numériques retenues :", len(feature_cols))

# Infinity (fréquent dans CIC-IDS-2017 : Flow Bytes/s, Flow Packets/s) -> NULL, puis lignes sans label supprimées
for c in feature_cols:
    df = df.withColumn(c, F.when(F.col(c).isNull() | (F.col(c) == float("inf")) | (F.col(c) == float("-inf")), None).otherwise(F.col(c)))
df = df.dropna(subset=["label"])
if SAMPLE_FRACTION < 1.0:
    df = df.sample(withReplacement=False, fraction=SAMPLE_FRACTION, seed=SEED)
print("Lignes après nettoyage :", df.count())

# ---------------- Cellule de code 7 ----------------
# EXPLICATION SIMPLE : on enlève les colonnes qui ont toujours la même valeur.
# POURQUOI : une colonne qui ne change jamais n'apprend rien au modèle, elle ne fait que l'alourdir.
# Colonnes constantes = aucune information pour le modèle -> supprimées
constant_cols = []
for c in feature_cols:
    if df.select(c).distinct().count() <= 1:
        constant_cols.append(c)
print("Colonnes constantes supprimées :", constant_cols)
feature_cols = [c for c in feature_cols if c not in constant_cols]
df = df.select(*feature_cols, "label")

# ---------------- Cellule de code 8 ----------------
# EXPLICATION SIMPLE : on coupe les données en 80% pour apprendre (train) et 20% pour examiner (test).
# POURQUOI : si on teste sur les mêmes données que l'apprentissage, la note est fausse (c'est comme réviser avec les réponses).
train_df, test_df = df.randomSplit([0.8, 0.2], seed=SEED)
print("Train :", train_df.count(), "| Test :", test_df.count())
train_df.groupBy("label").count().show()
test_df.groupBy("label").count().show()

# ---------------- Cellule de code 9 ----------------
# EXPLICATION SIMPLE : on fabrique la 'recette' qui transforme les chiffres bruts en vecteur que le modèle comprend.
# POURQUOI : le modèle ne lit pas un tableau, il lit un vecteur. Imputer remplace les trous par la médiane, Scaler met toutes les colonnes à la même échelle.
from pyspark.ml.feature import Imputer, VectorAssembler, StandardScaler
imputer = Imputer(inputCols=feature_cols, outputCols=[c + "_imp" for c in feature_cols], strategy="median")
assembler = VectorAssembler(inputCols=[c + "_imp" for c in feature_cols], outputCol="features_raw", handleInvalid="skip")
scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)
FEATURE_STAGES = [imputer, assembler, scaler]

# ---------------- Cellule de code 10 ----------------
# EXPLICATION SIMPLE : la baseline = deviner toujours la classe la plus fréquente, sans intelligence.
# POURQUOI : c'est la note de référence. Un vrai modèle doit faire BEAUCOUP mieux que ça, surtout sur les attaques.
majority = train_df.groupBy("label").count().orderBy("count", ascending=False).first()["label"]
baseline_pred = test_df.withColumn("prediction", F.lit(float(majority)))
print("Classe majoritaire du train :", majority)

# ---------------- Cellule de code 11 ----------------
# EXPLICATION SIMPLE : une seule fonction pour noter chaque modèle de la même façon + afficher sa matrice de confusion.
# POURQUOI : la matrice montre les 2 erreurs qui comptent : attaques ratées (FN, le plus grave) et fausses alertes (FP).
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
def evaluate(predictions, name):
    ev = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
    row = {"modele": name,
           "accuracy": ev.evaluate(predictions, {ev.metricName: "accuracy"}),
           "precision": ev.evaluate(predictions, {ev.metricName: "weightedPrecision"}),
           "recall": ev.evaluate(predictions, {ev.metricName: "weightedRecall"}),
           "f1": ev.evaluate(predictions, {ev.metricName: "f1"})}
    # Métriques spécifiques ATTACK (label=1) : TP / FP / FN
    tp = predictions.filter((F.col("label")==1.0) & (F.col("prediction")==1.0)).count()
    fp = predictions.filter((F.col("label")==0.0) & (F.col("prediction")==1.0)).count()
    fn = predictions.filter((F.col("label")==1.0) & (F.col("prediction")==0.0)).count()
    row["precision_attack"] = tp/(tp+fp) if (tp+fp) else 0.0
    row["recall_attack"] = tp/(tp+fn) if (tp+fn) else 0.0
    row["f1_attack"] = (2*row["precision_attack"]*row["recall_attack"]/(row["precision_attack"]+row["recall_attack"])
                        if (row["precision_attack"]+row["recall_attack"]) else 0.0)
    print(name, row)
    print("Matrice de confusion (label x prediction) :")
    predictions.groupBy("label", "prediction").count().orderBy("label", "prediction").show()
    return row
results = [evaluate(baseline_pred, "Baseline (majoritaire)")]

# ---------------- Cellule de code 12 ----------------
# EXPLICATION SIMPLE : on entraîne 3 modèles différents avec la même recette, puis on les compare.
# POURQUOI : on ne choisit pas un modèle au hasard ; la prof (TP2) et la fiche demandent une comparaison honnête de 3 techniques.
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier

candidates = {
    "LogisticRegression": LogisticRegression(labelCol="label", featuresCol="features", maxIter=20),
    "RandomForest": RandomForestClassifier(labelCol="label", featuresCol="features", numTrees=50, seed=SEED),
    "GBT": GBTClassifier(labelCol="label", featuresCol="features", maxIter=50, seed=SEED),
}
fitted = {}
for name, clf in candidates.items():
    model = Pipeline(stages=FEATURE_STAGES + [clf]).fit(train_df)
    fitted[name] = model
    results.append(evaluate(model.transform(test_df), name))

# ---------------- Cellule de code 13 ----------------
# EXPLICATION SIMPLE : on met les notes des modèles dans un petit tableau trié (Pandas sert juste à AFFICHER ce petit tableau, pas à traiter les grosses données).
# CE QUE TU DOIS VOIR : le meilleur modèle en haut = celui avec le meilleur F1 sur ATTACK.
import pandas as pd
comparison = pd.DataFrame(results).sort_values("f1_attack", ascending=False)
comparison  # Tableau comparatif = sortie à montrer : le meilleur modèle = F1 ATTACK le plus élevé

# ---------------- Cellule de code 14 ----------------
# EXPLICATION SIMPLE : on entraîne 3 modèles différents avec la même recette, puis on les compare.
# POURQUOI : on ne choisit pas un modèle au hasard ; la prof (TP2) et la fiche demandent une comparaison honnête de 3 techniques.
from pyspark.ml.feature import PCA as SparkPCA
best_name = comparison.iloc[0]["modele"]
print("Meilleur modèle avant tuning :", best_name)
# PCA s'insère après le scaler ; on le teste avec le meilleur classifieur, k = min(20, nb features)
pca = SparkPCA(k=min(20, len(feature_cols)), inputCol="features", outputCol="features_pca")
clf_pca = candidates[best_name].copy().setFeaturesCol("features_pca")
model_pca = Pipeline(stages=FEATURE_STAGES + [pca, clf_pca]).fit(train_df)
evaluate(model_pca.transform(test_df), best_name + " + PCA")

# ---------------- Cellule de code 15 ----------------
# EXPLICATION SIMPLE : on entraîne 3 modèles différents avec la même recette, puis on les compare.
# POURQUOI : on ne choisit pas un modèle au hasard ; la prof (TP2) et la fiche demandent une comparaison honnête de 3 techniques.
from pyspark.ml.tuning import ParamGridBuilder, CrossValidator
best_clf = candidates[best_name]
if best_name == "RandomForest":
    grid = ParamGridBuilder().addGrid(best_clf.numTrees, [50, 100]).addGrid(best_clf.maxDepth, [5, 10]).build()
elif best_name == "GBT":
    grid = ParamGridBuilder().addGrid(best_clf.maxDepth, [3, 5]).addGrid(best_clf.maxIter, [50, 100]).build()
else:
    grid = ParamGridBuilder().addGrid(best_clf.regParam, [0.0, 0.1]).addGrid(best_clf.elasticNetParam, [0.0, 0.5]).build()

cv = CrossValidator(estimator=Pipeline(stages=FEATURE_STAGES + [best_clf]),
                    estimatorParamMaps=grid,
                    evaluator=MulticlassClassificationEvaluator(labelCol="label", metricName="f1"),
                    numFolds=3, seed=SEED, parallelism=2)
cv_model = cv.fit(train_df)
final_model = cv_model.bestModel
results.append(evaluate(final_model.transform(test_df), best_name + " (tuné)"))

# ---------------- Cellule de code 16 ----------------
# EXPLICATION SIMPLE : on calcule l'AUC (demandee dans le TP2) pour le modele tune, sur le test.
from pyspark.ml.evaluation import BinaryClassificationEvaluator
final_pred = final_model.transform(test_df)
auc_eval = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
print("AUC (areaUnderROC) du modele final tune :", auc_eval.evaluate(final_pred))

# ---------------- Cellule de code 17 ----------------
# EXPLICATION SIMPLE : on sauvegarde TOUT le Pipeline (prétraitement + modèle tuné) dans HDFS.
# POURQUOI : c'est TON livrable. D (streaming) rechargera ce fichier tel quel ; il n'aura pas à refaire le prétraitement.
final_model.write().overwrite().save(MODEL_PATH)
# Liste des features attendues par le modèle : à transmettre à D (streaming)
with open("features_ids_v1.txt", "w") as f:
    f.write("\n".join(feature_cols))
print("Modèle sauvegardé :", MODEL_PATH)
print("Features attendues en streaming :", feature_cols)

# ---------------- Cellule de code 18 ----------------
# EXPLICATION SIMPLE : on recharge le modèle depuis HDFS et on prédit avec, pour prouver que le fichier sauvegardé fonctionne vraiment.
# CE QUE TU DOIS VOIR : un tableau de prédictions, sans erreur.
from pyspark.ml import PipelineModel
loaded = PipelineModel.load(MODEL_PATH)
pred_before = final_model.transform(test_df).select("label", "prediction")
pred_after = loaded.transform(test_df).select("label", "prediction")
print("Rechargement OK — lignes test :", pred_after.count())
pred_after.show(10)

# ---------------- Cellule de code 19 ----------------
# EXPLICATION SIMPLE : on simule ce que fera D : prédire sur des événements SANS réponse connue.
# POURQUOI : en vrai (Kafka/streaming), les attaques arrivent sans étiquette ; le modèle doit décider seul.
new_events = test_df.drop("label")  # simule les événements Kafka/HDFS sans vérité terrain
new_pred = loaded.transform(new_events)
new_pred.select(*feature_cols[:3], "prediction", "probability").show(10, truncate=False)
# Agrégation métier (comme la fin du TP2) : part d'attaques détectées
new_pred.groupBy("prediction").count().show()

# ---------------- Cellule de code 20 ----------------
# EXPLICATION SIMPLE : on fabrique la 'recette' qui transforme les chiffres bruts en vecteur que le modèle comprend.
# POURQUOI : le modèle ne lit pas un tableau, il lit un vecteur. Imputer remplace les trous par la médiane, Scaler met toutes les colonnes à la même échelle.
import json
livrable_D = {
    # 1. Modèle + format
    "model_path": MODEL_PATH,
    "model_format": "Spark ML (pyspark.ml) - PipelineModel",
    "model_load": "from pyspark.ml import PipelineModel; model = PipelineModel.load(MODEL_PATH)",
    # 2. Features exactes, dans l'ordre d'entree du VectorAssembler
    "features_in_order": feature_cols,
    # 3. Pretraitement inclus dans le PipelineModel sauvegarde (dans l'ordre)
    "preprocessing_pipeline": [
        "Nettoyage en amont : doublons supprimes, Infinity -> NULL, colonnes constantes supprimees, colonnes de fuite supprimees (Flow ID, Source/Destination IP, Timestamp, Source Port)",
        "Imputer(strategy='median') sur chaque feature -> colonnes *_imp (appris sur le train uniquement)",
        "VectorAssembler(inputCols=features *_imp, outputCol='features_raw', handleInvalid='skip')",
        "StandardScaler(inputCol='features_raw', outputCol='features', withMean=True, withStd=True)"
    ],
    # 4. Correspondance prediction -> classe
    "prediction_mapping": {
        "0.0": "BENIGN - trafic normal (Label CIC-IDS-2017 == 'BENIGN')",
        "1.0": "ATTACK - toute autre etiquette CIC-IDS-2017 (ex. DoS, DDoS, PortScan, Brute Force, Web Attack, Bot, Infiltration, Heartbleed) regroupee en classe attaque"
    },
    "label_definition": "label = 0.0 si Label == 'BENIGN', sinon 1.0 - classification binaire, pas une classe par type d'attaque"
}
with open("livrable_pour_D.json", "w", encoding="utf-8") as f:
    json.dump(livrable_D, f, ensure_ascii=False, indent=2)
print(json.dumps(livrable_D, ensure_ascii=False, indent=2))
print("Fichier a envoyer a D avec ce notebook : livrable_pour_D.json + le chemin du modele ci-dessus")

# ---------------- Cellule de code 21 ----------------
# EXPLICATION SIMPLE : on éteint proprement Spark à la toute fin.
spark.stop()
print("Notebook tâche C terminé.")
