# BankFraud AI — Détection de fraude bancaire en temps réel

Projet académique EMSI | Processus décisionnel Big Data. Pipeline CDC Kappa, Delta Lake bronze/silver/gold, Spark MLlib, MLOps, restitution. Données 100 % synthétiques, aucune donnée bancaire réelle. **Prototype de quasi temps réel par micro-lots, non production.**

## 1. Architecture

```mermaid
flowchart LR
  A[Générateur historique et live] --> B[(PostgreSQL transactions)]
  B --> C[Debezium Kafka Connect]
  C --> D[(Kafka CDC)]
  D --> E[Structured Streaming]
  E --> F[(Bronze Delta)]
  F --> G[Great Expectations + règles]
  G --> H[(Silver Delta)]
  G --> Q[(Quarantaine)]
  H --> I[Features + MLlib]
  I --> M[MLflow]
  I --> J[(Gold scores et cube Spark SQL)]
  J --> K[(PostgreSQL serving)]
  K --> L[Streamlit]
  K --> N[Grafana]
  O[Airflow] -. orchestre .-> C
  O -. orchestre .-> E
  O -. orchestre .-> I
  O -. orchestre .-> J
  D -. rejeu isolé .-> R[(Replay Delta)]
```

Kappa : une seule ingestion CDC pour historique et live, traitement batch du ML sur Silver, rejeu Kafka avec nouveau checkpoint et seuil modifié. Les événements sont immuables; mises à jour/suppressions CDC sont hors périmètre, rejetées.

## 2. Installation Windows / VS Code

- Docker Desktop en mode conteneurs Linux avec Compose v2, WSL 2, Git, accès Internet aux registres Docker, PyPI et Maven.
- Recommandé : 16 Go RAM physique (allouer 10–12 Go à Docker/WSL), 30 Go libres. Pour un PC plus modeste, faire la démo avec 2 000 lignes et chemin sans Airflow d'abord.
- Extraire le ZIP. Ouvrir **BankFraudAI** dans VS Code. Terminal PowerShell :

```powershell
Copy-Item .env.example .env
docker compose config
docker compose --profile tools build worker
docker compose --profile orchestration build airflow
docker compose --profile orchestration up -d postgres kafka connect mlflow dashboard grafana airflow
docker compose --profile orchestration ps
```

Le premier téléchargement peut durer plusieurs minutes. Modifier les mots de passe de .env avant le premier démarrage si nécessaire. Les images et les JAR Spark sont téléchargés au premier build/exécution. Si machine ARM, ajuster JAVA_HOME dans Dockerfile.

## 3. Chemin officiel Airflow (à montrer au professeur)

1. Ouvrir http://localhost:8080. Utilisateur **admin**. Mot de passe : `docker compose --profile orchestration exec airflow cat /airflow/standalone_admin_password.txt` ou consulter les logs Airflow.
2. Chercher le DAG **bank_fraud_kappa**, activer le DAG, puis Trigger DAG.
3. Attendre les 5 tâches vertes : configure_cdc → seed_history → bronze_silver_quality → train_track_mlflow → gold_cube_publish.
4. Ouvrir MLflow http://localhost:5000, expérience BankFraudAI. Les runs de validation comparent LogisticRegression & RandomForest; le run sélectionné affiche les métriques test réelles et le modèle.
5. Dashboard http://localhost:8501 : sélectionner « Historique complet ». Grafana http://localhost:3000 (admin / ANALYST_PASSWORD, défaut fraud_demo_read). Le dashboard BankFraud AI - Monitoring est provisionné.

Si le DAG échoue, consulter le log de la tâche et le chapitre dépannage. N'exécuter jamais le DAG en parallèle avec le service realtime.

### Alternative sans Airflow (utile pour dépannage)
Après avoir construit worker :
```powershell
docker compose up -d postgres kafka connect mlflow dashboard grafana
docker compose run --rm worker python -m src.connector
docker compose run --rm worker python -m src.generator seed
docker compose run --rm worker python -m src.pipeline ingest --expected 50000
docker compose run --rm worker python -m src.pipeline train
docker compose run --rm worker python -m src.pipeline score
```
Adapter --expected au HISTORICAL_COUNT dans .env. Les services profilés démarrent implicitement avec compose run.

## 4. Démonstration live

Après la réussite du DAG (ou du chemin alternatif), lancer :
```powershell
docker compose --profile live up -d realtime
docker compose --profile live logs -f realtime
```
Dans un deuxième terminal :
```powershell
docker compose run --rm worker python -m src.generator live --count 40 --rate 2
docker compose run --rm worker python -m src.generator fraud --count 12 --rate 2
docker compose run --rm worker python -m src.generator bad --count 3 --rate 2
```

Dans Streamlit, choisir « Temps réel (24 h) » : les transactions et alertes s'actualisent toutes les 5 secondes. Les événements fraud simulent des comportements suspects; certains peuvent ne pas être alertés (classification imparfaite). Les bad contiennent des montants négatifs; Bronze conserve la source et Silver les exclut. Grafana affiche le monitoring; choisir Last 15 minutes. La durée réelle d'un micro-lot dépend de la machine (les tests qualité et Delta + cube peuvent dépasser 5 s).

```powershell
docker compose run --rm worker python -m src.pipeline status
docker compose exec postgres psql -U fraud -d bank -c "SELECT * FROM pipeline_runs ORDER BY processed_at DESC LIMIT 10;"
docker compose exec postgres psql -U fraud -d bank -c "SELECT COUNT(*), SUM(alert) FROM scores;"
```

## 5. Rejeu Kappa (exigence professorale)
Arrêter realtime et attendre son arrêt. Le modèle et les données production restent intacts :
```powershell
docker compose --profile live stop realtime
docker compose run --rm worker python -m src.pipeline replay --replay-id seuil-v2
docker compose --profile live up -d realtime
```
Le rejeu relit Kafka à partir du plus ancien offset retenu, utilise un checkpoint neuf dans /lake/replays/seuil-v2, augmente le seuil du modèle actif de 0.10 (plafond 0.95) et affiche nombre de lignes et distribution des alertes. Pour un autre rejeu choisir un nouvel ID. Les résultats ne sont pas publiés en production. Limite : rétention Kafka de 7 jours.

## 6. Fichiers et données

- src/generator.py : historique reproductible, générateur de live et anomalies.
- src/connector.py : déploiement REST du connecteur Debezium.
- src/pipeline.py : Bronze, GE, Silver, features, entraînement, Gold, scoring, replay.
- src/dashboard.py : Streamlit (équivalent métier de Superset).
- dags/fraud_dag.py : DAG batch d'initialisation/retraining, live supervisé par Compose.
- infra/ : PostgreSQL, Grafana datasource et dashboard.
- docs/catalog.yml : dictionnaire de métadonnées et lignage.
- docs/SECURITE_RGPD.md : sécurité et conformité (contrôles locaux et limites).
- docs/FICHE_PROPOSITION.md et CONTRIBUTIONS.md : formulaires à personnaliser.
- tests/ : tests locaux unitaires et de configuration.

Spark Structured Streaming transforme chaque micro-lot. Bronze préserve payload/offset. GE enregistre un rapport par batch dans /lake/quality. Les règles Spark isolent les événements invalides et les doublons. Silver fusionne sur tx_id; Gold score chaque tx_id et agrège via Spark SQL en heure/canal/pays. Le dashboard se connecte via un compte analyste lecture seule. PostgreSQL contient une vue équivalente au cube pour lecture interactive.

### ML
Séparation chronologique 60/20/20; pondération de classes uniquement calculée sur train; choix de modèle selon AUC PR de validation; choix seuil F1 sur validation; test final indépendant. Features : log(amount), ratio montant/moyenne, tx_count_1h, log(distance), appareil nouveau, international, heure de nuit. Aucune feature ne contient le label. Les habitudes de compte sont des données contextuelles simulées fournies à la transaction, pas recalculées à partir de l'historique. Le modèle ne connaît pas de label live et ne prouve aucun résultat sur de vraies fraudes. Les scores pondérés ne sont pas des probabilités calibrées.

## 7. Dépannage
- `docker compose ps`, puis `docker compose logs --tail 100 SERVICE`.
- Connect non prêt : attendre, vérifier http://localhost:8083/connectors/bank-cdc/status. Si FAILED, lire la trace.
- Spark ne démarre pas : accès Maven requis, mémoire Docker suffisante. Attendre le téléchargement des JAR.
- Spark streaming tourne mais dashboard vide : s'assurer d'avoir scoré l'historique et lancé realtime. Vérifier les logs et sélectionner la bonne période.
- Grafana sans courbes : choisir une période contenant le scoring (temps scored_at, non event_time historique).
- Relancer Airflow : arrêter realtime avant, lancer le DAG, puis redémarrer realtime pour charger le modèle actif.
- Port déjà utilisé : modifier uniquement le port hôte avant les deux-points dans compose.
- Arrêt sans perte de données : `docker compose --profile live --profile orchestration stop`.
- **Suppression totale irréversible** : `docker compose --profile live --profile orchestration --profile tools down -v` (seulement si voulu).
- Docker Desktop absent : installer puis redémarrer; python local seul ne remplace pas les services.

## 8. Dépôt Git
```powershell
git init
git add .
git commit -m "Initial BankFraud AI pipeline"
```
Créer un dépôt privé sur GitHub, puis associer son URL réelle et push. Ne pas publier .env ni des données bancaires.

## 9. Validation et limites
Tests locaux : `python -m unittest discover -s tests` (PyYAML nécessaire). Les tests de lancement Docker, du connecteur, de Spark/GE, du DAG et de l'interface doivent encore être exécutés sur Docker Desktop : l'environnement de création ne dispose pas de Docker et des dépendances distribuées. Aucune métrique Spark d'évaluation n'est inventée. Le rapport technique doit être finalisé avec les valeurs réellement calculées, captures et noms de contributeurs. Prototype mono-nœud, sans haute disponibilité, TLS ni gestion automatisée de rétention. Le catalogue est statique.

## 10. Script de démonstration Windows (optionnel)

Dans PowerShell : `powershell -ExecutionPolicy Bypass -File .\DEMO.ps1 -Phase Prepare`. Déclencher ensuite le DAG dans Airflow, puis `-Phase Live` une fois le DAG réussi. Les phases Status, Replay et Stop sont documentées dans docs/DEMONSTRATION.md. Le script ne supprime pas les volumes.
