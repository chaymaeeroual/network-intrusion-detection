# Partie D — Inférence et reprise sur HDFS

La partie D consomme les événements Kafka de la partie A, projette les 68 entrées numériques du modèle C et enregistre les prédictions binaires dans PostgreSQL. Spark charge depuis HDFS le pipeline entraîné, qui applique l’imputation, l’assemblage et la standardisation avant la classification par GBT. La base conserve le label fourni avec l’événement et la prédiction calculée (`0.0 = BENIGN`, `1.0 = ATTACK`).

## Résultats du 29 novembre 2026

Le modèle fourni dans `ids_v1.zip` a été testé sur deux workers Spark 3.5.7, avec un topic Kafka et une base PostgreSQL dédiés. Les checkpoints étaient sur HDFS. Les événements de cet essai étaient synthétiques.

| Phase | Vérification | Résultat |
| --- | --- | --- |
| Premier lancement | Deux identifiants uniques et une réémission | Deux lignes en base |
| Redémarrage | Même checkpoint HDFS, ajout d’un identifiant et nouvelle réémission | Trois lignes, prédictions précédentes conservées |
| Relecture | Nouveau checkpoint HDFS et lecture depuis le premier offset disponible | Les trois lignes restent identiques |
| Nettoyage PostgreSQL | Tables intermédiaires après le test | Zéro |

Le checkpoint mémorise la progression Kafka. La clé primaire `event_id` et l’insertion `ON CONFLICT DO NOTHING` empêchent les doublons même lors d’une relecture. Le test valide l’intégration et la reprise. L’évaluation de la qualité du classifieur sur le jeu de test est documentée par la partie C.

## Démonstration

1. Montrer le master et les deux workers dans l’interface Spark, puis le modèle `ids_v1` dans HDFS.
2. Lancer le job avec `AVAILABLE_NOW=true` et un checkpoint HDFS dédié. Publier ou préparer deux événements uniques et répéter l’un des identifiants. Montrer les deux lignes dans PostgreSQL.
3. Ajouter un événement et réémettre le même doublon, puis relancer le job avec le même checkpoint. Montrer les trois lignes et les fichiers HDFS `offsets` et `commits`.
4. Rejouer le topic avec un nouveau checkpoint et vérifier que le nombre de lignes et les prédictions sont identiques.

Requête de vérification à exécuter sur la base dédiée à la démonstration.

```sql
SELECT event_id, event_ts, actual_label, prediction
FROM intrusion_predictions
ORDER BY event_id;
```

## Contribution individuelle au rapport

Aya Larhlimi a pris en charge la consommation Kafka dans Spark Structured Streaming, la validation des événements, l’intégration du modèle C, l’écriture PostgreSQL et la vérification de la reprise sur le cluster distribué avec HDFS. La contribution de la partie C couvre l’entraînement, le prétraitement sauvegardé et l’évaluation du modèle.
