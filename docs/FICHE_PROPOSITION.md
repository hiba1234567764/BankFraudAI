# Fiche de proposition - BankFraud AI
**Titre :** Détection de fraude bancaire en temps quasi réel avec IA et Big Data.

**Problème métier :** Prioriser les transactions potentiellement frauduleuses pour une revue humaine, sans bloquer automatiquement les clients. Réduire les faux négatifs tout en limitant le volume d'alertes.

**Sources et volumétrie :** 50 000 transactions historiques synthétiques configurables (jusqu'à plusieurs centaines de milliers selon RAM) et un flux de transactions en continu simulé dans PostgreSQL. CDC avec Debezium/Kafka Connect, topic Kafka. Montants MAD, canal, pays, habitudes de compte simulées, label fraude historique.

**Architecture :** Kappa + médaillon Delta Lake. Le même journal CDC traite le passé et le direct; le modèle est entraîné en batch sur Silver historique. Le rejeu Kafka dans un namespace distinct prouve l'évolution du seuil sans remonter une deuxième chaîne.

**Question et KPI :** P(transaction suspecte), PR-AUC, ROC-AUC, rappel, précision, F1 et matrice de confusion. Nombre de transactions, taux d'alerte, montant suspect, durée des micro-lots et rejets de qualité.

**Gouvernance :** Données entièrement synthétiques, identifiants pseudonymes, minimisation, analyste en lecture seule, catalogue YAML et séparation des couches. RGPD : politique de rétention, droits d'accès, suppression et audit à industrialiser.

**Rôles proposés :**
- Membre 1 : ingestion CDC, Delta Lake et qualité GE.
- Membre 2 : cube Spark SQL, feature engineering, Spark MLlib.
- Membre 3 : Airflow, MLflow, Streamlit, Grafana et gouvernance.

**Stack :** Docker Compose, PostgreSQL, Kafka, Debezium, Spark, Delta Lake, Great Expectations, MLflow, Airflow, Streamlit, Grafana.
