# Démonstration en direct - BankFraud AI
Cette procédure sert à présenter le **véritable pipeline** sur votre PC. Le build et les tests d'intégration restent à exécuter sous Docker Desktop. Les résultats ne doivent pas être annoncés avant observation.

## Préparer avant la soutenance
1. Installer Docker Desktop (Linux/WSL2), Git et VS Code. Ouvrir le dépôt.
2. Terminal PowerShell, dans le dossier racine : `powershell -ExecutionPolicy Bypass -File .\DEMO.ps1 -Phase Prepare` (le réglage s'applique uniquement à ce processus).
3. Ouvrir Airflow à http://localhost:8080, récupérer le mot de passe indiqué, activer et déclencher le DAG bank_fraud_kappa. Attendre les cinq tâches en vert.
4. Vérifier MLflow, Gold et le dashboard historique. Noter **les métriques réellement mesurées**. Reporter ces valeurs dans le rapport et dans la soutenance avant remise.
5. Faire une répétition complète et vérifier le temps des micro-lots. Si le premier build est long, le faire avant la présentation.

## Ordre conseillé pendant la démonstration (8 à 12 minutes, sans compter le premier build)
| Étape | Action | Preuve observable |
|---|---|---|
| 1 : Infrastructure | `docker compose --profile orchestration ps` | Services UP |
| 2 : CDC | Ouvrir http://localhost:8083/connectors/bank-cdc/status | Connecteur et tâches RUNNING |
| 3 : Airflow | Montrer DAG bank_fraud_kappa | Cinq tâches réussies |
| 4 : MLflow | Ouvrir http://localhost:5000 | Comparaison LR/RF, run sélectionné, métriques et modèle |
| 5 : Métier | Ouvrir http://localhost:8501 puis historique complet | Scores historiques, montant signalé, alertes |
| 6 : Flux réel | `powershell -ExecutionPolicy Bypass -File .\DEMO.ps1 -Phase Live` | 40 opérations live, 12 suspectes, 3 invalides injectées |
| 7 : Dashboard live | Choisir Temps réel (24 h) | Les transactions et alertes évoluent |
| 8 : Grafana | http://localhost:3000, dashboard Fraud, plage 15 minutes | Débit, alertes, rejets, durée |
| 9 : Qualité | `powershell -ExecutionPolicy Bypass -File .\DEMO.ps1 -Phase Status` | Rejets après arrivée des 3 montants négatifs |
| 10 : Rejeu Kappa | `powershell -ExecutionPolicy Bypass -File .\DEMO.ps1 -Phase Replay` | Distribution retournée après seuil modifié, espace isolé |

Ne pas attendre exactement 12 alertes : les cas suspects peuvent être classés négatifs. Les événements invalides ne doivent pas être scorés. Les charges historiques sont synthétiques. Le trigger est de 5 secondes, durée effective variable.

## Tableau de validation (renseigner à la répétition)
- [ ] Docker et les interfaces sont accessibles.
- [ ] Connecteur CDC RUNNING.
- [ ] Les cinq tâches Airflow réussissent.
- [ ] Le modèle est présent dans MLflow et active.json.
- [ ] PR-AUC, ROC-AUC, précision, rappel et F1 relevés.
- [ ] Les nouvelles transactions arrivent dans Streamlit.
- [ ] Les montants négatifs sont rejetés (hors scores).
- [ ] Grafana met à jour débit/rejets.
- [ ] Le rejeu Kafka utilise un nouveau checkpoint et ne modifie pas le serving.
- [ ] Arrêt sans suppression : `powershell -ExecutionPolicy Bypass -File .\DEMO.ps1 -Phase Stop`.

Consulter README.md pour le dépannage et le chemin alternatif.
