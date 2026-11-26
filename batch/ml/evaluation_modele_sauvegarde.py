# ================================================================
# Tache C - EVALUATION du modele deja entraine et sauvegarde
# Ce script NE re-entraine RIEN : il recharge le PipelineModel
# depuis HDFS et le re-evalue sur le MEME test (meme nettoyage,
# meme split, meme seed 42 que le run d'entrainement).
# Il affiche aussi COMMENT le modele predit : exemples ligne par
# ligne (vraie classe, prediction, probabilites).
# Usage : spark-submit --master spark://spark-master:7077 ce_fichier.py
# ================================================================

# ----- 1. Configuration (identique au run d'entrainement) -----
DATA_PATH = "hdfs://namenode:9000/data/csv/*.csv"
LABEL_COL_RAW = "Label"
MODEL_PATH = "hdfs://namenode:9000/data/models/ids_v1"
SEED = 42

# ----- 2. Demarrage de Spark sur le cluster -----
from pyspark.sql import SparkSession
spark = (SparkSession.builder
         .appName("TacheC-Evaluation-Modele-Sauvegarde")
         .master("spark://spark-master:7077")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
print("Spark :", spark.version, "| master :", spark.sparkContext.master)

# ----- 3. Lecture du fichier CIC (meme code que l'entrainement) -----
df_raw = (spark.read.option("header", True).option("inferSchema", True)
          .csv(DATA_PATH))
df = df_raw.toDF(*[c.strip() for c in df_raw.columns])
print("Lignes :", df.count(), "| Colonnes :", len(df.columns))

# ----- 4. Creation du label 0/1 (avec le correctif du 2026-11-26) -----
from pyspark.sql import functions as F
LEAKAGE_COLS = ["Flow ID", "Source IP", "Src IP", "Destination IP", "Dst IP",
                "Timestamp", "Source Port", "Src Port"]
cols_to_drop = [c for c in LEAKAGE_COLS if c in df.columns]
df = df.withColumnRenamed(LABEL_COL_RAW, "Label_texte_original")
df = df.withColumn("label", F.when(F.upper(F.trim(F.col("Label_texte_original"))) == "BENIGN", 0.0).otherwise(1.0))
df = df.drop(*cols_to_drop, "Label_texte_original")

# ----- 5. Nettoyage (identique : doublons, Infinity, constantes) -----
before = df.count()
df = df.dropDuplicates()
print("Doublons supprimés :", before - df.count())
feature_cols = [c for c, t in df.dtypes if c != "label" and t in ("int", "bigint", "double", "float", "long")]
for c in feature_cols:
    df = df.withColumn(c, F.when(F.col(c).isNull() | (F.col(c) == float("inf")) | (F.col(c) == float("-inf")), None).otherwise(F.col(c)))
df = df.dropna(subset=["label"])
constant_cols = []
for c in feature_cols:
    if df.select(c).distinct().count() <= 1:
        constant_cols.append(c)
print("Colonnes constantes supprimées :", constant_cols)
feature_cols = [c for c in feature_cols if c not in constant_cols]
df = df.select(*feature_cols, "label")
print("Lignes après nettoyage :", df.count(), "| Features :", len(feature_cols))

# ----- 6. Meme split 80/20 avec la meme seed = le meme test -----
train_df, test_df = df.randomSplit([0.8, 0.2], seed=SEED)
print("Train :", train_df.count(), "| Test :", test_df.count())
test_df.groupBy("label").count().show()

# ----- 7. Chargement du modele sauvegarde (celui que D utilisera) -----
from pyspark.ml import PipelineModel
model = PipelineModel.load(MODEL_PATH)
print("Modèle rechargé depuis :", MODEL_PATH)
print("Nombre d'étapes du pipeline :", len(model.stages))
for i, stage in enumerate(model.stages):
    print("  étape", i, ":", type(stage).__name__)

# ----- 8. Predictions sur le test -----
pred = model.transform(test_df)

# ----- 9. Evaluation complete (meme fonction que l'entrainement) -----
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, BinaryClassificationEvaluator
ev = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
print("=== EVALUATION DU MODELE FINAL SAUVEGARDE (sur le test) ===")
print("Accuracy  :", ev.evaluate(pred, {ev.metricName: "accuracy"}))
print("Precision :", ev.evaluate(pred, {ev.metricName: "weightedPrecision"}))
print("Recall    :", ev.evaluate(pred, {ev.metricName: "weightedRecall"}))
print("F1        :", ev.evaluate(pred, {ev.metricName: "f1"}))
tp = pred.filter((F.col("label") == 1.0) & (F.col("prediction") == 1.0)).count()
fp = pred.filter((F.col("label") == 0.0) & (F.col("prediction") == 1.0)).count()
fn = pred.filter((F.col("label") == 1.0) & (F.col("prediction") == 0.0)).count()
tn = pred.filter((F.col("label") == 0.0) & (F.col("prediction") == 0.0)).count()
print("Attaques bien détectées (TP) :", tp)
print("Attaques ratées       (FN) :", fn)
print("Fausses alertes       (FP) :", fp)
print("Normaux bien classés  (TN) :", tn)
print("Precision ATTACK :", tp / (tp + fp) if (tp + fp) else 0.0)
print("Recall ATTACK    :", tp / (tp + fn) if (tp + fn) else 0.0)
auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
print("AUC :", auc.evaluate(pred))
print("Matrice de confusion (label x prediction) :")
pred.groupBy("label", "prediction").count().orderBy("label", "prediction").show()

# ----- 10. COMMENT il predit : exemples concrets -----
print("=== EXEMPLES DE PREDICTIONS (label reel | prediction | probabilites [BENIGN, ATTACK]) ===")
pred.select("label", "prediction", "probability").show(20, truncate=False)
print("Répartition des prédictions sur tout le test :")
pred.groupBy("prediction").count().show()

spark.stop()
print("Evaluation terminée.")
