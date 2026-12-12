# Partie 6 — GraphX et données communes

Le fichier `notebooks/06_graphx.scala` s’exécute avec Spark 3.5.8, Scala 2.12.18 et Java 17. L’image du projet fournit GraphX. Le fichier est monté dans Jupyter par Docker Compose. Le shell Scala utilise le master et la configuration S3A de l’image.

## Exécution sur le cluster

Depuis la racine du dépôt, démarrer les services si nécessaire. Arrêter les sessions Spark qui occupent déjà les deux cœurs. Réutiliser le shell Scala existant si celui-ci est déjà connecté.

```bash
docker compose --env-file .env.bilal up -d minio minio-init spark-master spark-worker-1 spark-worker-2 jupyter
docker compose --env-file .env.bilal exec jupyter /opt/spark/bin/spark-shell \
  --master spark://spark-master:7077 --name Bilal-Partie6-GraphX
```

À l’invite Scala, saisir chaque ligne séparément. La première charge le code. La deuxième reproduit les captures sur six sommets. La troisième analyse le jeu enrichi proposé pour le travail commun.

```scala
:load /home/lab/notebooks/06_graphx.scala
GraphXBilal.run(spark, mini = true)
GraphXBilal.run(spark)
```

L’exécution crée les tables si elles sont absentes et vérifie le contenu relu. Une divergence interrompt le traitement. Pour changer de jeu ou d’algorithme, choisir un nouveau nom de version dans le script. Conserver les captures de la sortie et de Spark UI avant de quitter avec `:quit`.

## Jeux de données et contrôles

| Jeu | Tenant | Sommets | Arêtes | Composantes |
|---|---|---:|---:|---|
| demo6_v1 | Tenant_A | 3 | 2 | 101 |
| demo6_v1 | Tenant_B | 3 | 2 | 201 |
| saas_v1 | Tenant_A | 7 | 8 | 101 |
| saas_v1 | Tenant_B | 7 | 5 | 201, 207 |

Les identifiants numériques sont attribués explicitement, uniques sur les deux tenants et conservés entre les exécutions. Chaque tenant est analysé séparément après contrôle des arêtes sur les données réunies. Une arête fictive de Bilal (101) vers Manager (202) vérifie le rejet d’un lien inter-tenant. Elle reste en mémoire pendant le test et ne rejoint jamais les tables partagées.

Le jeu enrichi permet de tester deux seuils proposés pour les alertes. Bilal possède trois rôles et trois rôles donnent accès à Dashboard. Nour (207) reste isolée pour vérifier que les deux implémentations affichent ses degrés à zéro. Une composante isolée ne constitue pas à elle seule une violation de l’isolation.

### Sous-graphe du Tenant_A dans saas_v1

```mermaid
flowchart TD
  u["101 · Bilal"] -->|HAS_ROLE| a["102 · Admin"]
  u -->|HAS_ROLE| r["105 · Reader"]
  u -->|HAS_ROLE| x["107 · Auditor"]
  s["104 · Salma"] -->|HAS_ROLE| r
  a -->|CAN_ACCESS| d["103 · Dashboard"]
  r -->|CAN_ACCESS| d
  x -->|CAN_ACCESS| d
  a -->|CAN_ACCESS| f["106 · Invoices"]
```

## Contrat proposé pour GraphFrames

Les deux implémentations utilisent les mêmes sources Parquet. Les chemins ci-dessous sont relatifs à `s3a://lake/`.

| Chemin | Colonnes |
|---|---|
| `silver/graph/saas_v1/vertices` | id (Long), tenant_id, type, name |
| `silver/graph/saas_v1/edges` | src et dst (Long), tenant_id, relationship |
| `gold/graph_analysis/graphx/saas_v1` | id, tenant_id, type, name, in_degree, out_degree, degree, component_id, pagerank |

Les trois degrés sont des entiers. Le numéro de composante est un Long et le score PageRank un Double. Le reste des attributs est en chaîne de caractères. Gold est partitionné par `tenant_id`. Garder les exports GraphFrames sous un chemin distinct.

Après installation de GraphFrames côté PySpark, charger ces tables depuis le même MinIO. Si chacun utilise sa propre machine, lancer le même script sur les deux machines avec la même version du jeu.

```python
from graphframes import GraphFrame
from pyspark.sql import functions as F

base = "s3a://lake/silver/graph/saas_v1"
v = spark.read.parquet(f"{base}/vertices")
e = spark.read.parquet(f"{base}/edges")
g = GraphFrame(v, e)
gx = spark.read.parquet("s3a://lake/gold/graph_analysis/graphx/saas_v1")
gf = (v.select("tenant_id", "id")
      .join(g.inDegrees, "id", "left")
      .join(g.outDegrees, "id", "left")
      .fillna(0, subset=["inDegree", "outDegree"])
      .select("tenant_id", "id", F.col("inDegree").alias("in_degree"),
              F.col("outDegree").alias("out_degree"),
              (F.col("inDegree") + F.col("outDegree")).alias("degree")))
ref = gx.select(*gf.columns)
assert gf.count() == ref.count() == 14
assert not gf.exceptAll(ref).take(1) and not ref.exceptAll(gf).take(1)
print("Degrés identiques pour les 14 sommets")
```

Pour le rapport, conserver une capture du test négatif, des métriques de chaque tenant, des partitions Gold et de la comparaison avec GraphFrames. PageRank mesure la centralité dans le graphe orienté. Un score élevé ne prouve pas une fraude. Pour mesurer les temps, comparer le même calcul de degrés sur le même jeu, en forçant sa matérialisation et en séparant la lecture et l’écriture. Sur 14 sommets, le coût de lancement des tâches domine souvent.
