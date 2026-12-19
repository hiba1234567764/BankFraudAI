<#
BankFraud AI - commandes de démonstration Windows
Exécuter depuis le dépôt, en PowerShell, Docker Desktop démarré.
Aucune suppression de volume. Voir docs/DEMONSTRATION.md.
#>
param(
    [ValidateSet('Prepare','Live','Status','Replay','Stop')]
    [string]$Phase = 'Prepare'
)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
function Invoke-Compose {
    & docker compose @args
    if ($LASTEXITCODE -ne 0) {
        throw ("docker compose a échoué (code " + $LASTEXITCODE + "). Consultez les logs du service.")
    }
}
& docker info --format '{{.ServerVersion}}'
if ($LASTEXITCODE -ne 0) { throw "Démarrez Docker Desktop et attendez que le moteur Linux soit prêt." }

switch ($Phase) {
    'Prepare' {
        if (-not (Test-Path '.env')) { Copy-Item '.env.example' '.env' }
        Invoke-Compose config --quiet
        # Aucun changement aux volumes ni lancement parallèle du stream lors d'un entraînement.
        Invoke-Compose --profile live stop realtime
        Invoke-Compose --profile tools build worker
        Invoke-Compose --profile orchestration build airflow
        Invoke-Compose --profile orchestration up -d postgres kafka connect mlflow dashboard grafana airflow
        Invoke-Compose --profile orchestration ps
        Write-Host ""
        Write-Host "Attendez qu'Airflow soit prêt, puis ouvrez http://localhost:8080"
        Write-Host "Identifiant: admin"
        Write-Host "Mot de passe: docker compose --profile orchestration exec airflow cat /airflow/standalone_admin_password.txt"
        Write-Host "Activez bank_fraud_kappa et cliquez Trigger DAG. Attendez les cinq tâches vertes."
        Write-Host "Une fois le DAG réussi: .\DEMO.ps1 -Phase Live"
    }
    'Live' {
        Write-Host "Vérification du modèle actif (le DAG doit avoir réussi)."
        Invoke-Compose run --rm worker python -c "from pathlib import Path; assert Path('/lake/models/active.json').exists(), 'Model absent: run Airflow DAG first'"
        Invoke-Compose --profile live up -d realtime
        Write-Host "Ouvrez http://localhost:8501 (Temps réel 24 h) et http://localhost:3000 (Last 15 minutes)."
        Start-Sleep -Seconds 10
        Invoke-Compose run --rm worker python -m src.generator live --count 40 --rate 2
        Invoke-Compose run --rm worker python -m src.generator fraud --count 12 --rate 2
        Invoke-Compose run --rm worker python -m src.generator bad --count 3 --rate 2
        Write-Host "55 événements injectés. Attendez le traitement avant de juger le résultat."
        Write-Host "Utilisez .\DEMO.ps1 -Phase Status pour vérifier scores et rejets."
    }
    'Status' {
        Invoke-Compose --profile live --profile orchestration ps
        Invoke-Compose run --rm worker python -m src.pipeline status
        Invoke-Compose exec -T postgres psql -U fraud -d bank -c "SELECT COUNT(*) AS scores_total, COALESCE(SUM(alert),0) AS alertes FROM scores;"
        Invoke-Compose exec -T postgres psql -U fraud -d bank -c "SELECT * FROM pipeline_runs ORDER BY processed_at DESC LIMIT 10;"
    }
    'Replay' {
        Invoke-Compose --profile live stop realtime
        $id = 'demo-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
        try {
            Invoke-Compose run --rm worker python -m src.pipeline replay --replay-id $id
        }
        finally {
            Invoke-Compose --profile live up -d realtime
        }
    }
    'Stop' {
        Invoke-Compose --profile live --profile orchestration stop
        Write-Host "Services arrêtés. Les volumes et données sont conservés."
    }
}
