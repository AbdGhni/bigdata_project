# Manifestes Kubernetes

Deux Jobs lancés par `src/run_all.sh` (étapes 2 et 4) dans le namespace Onyxia de l'utilisateur.

| Fichier | Job | Image | Rôle |
|---|---|---|---|
| `job-ingest-bronze.yaml` | `agb-ingest-bronze` | `curlimages/curl` (init) + `amazon/aws-cli` | télécharge les 2 CSV AGRIBALYSE, contrôle la taille totale [1 Mo ; 5 Mo], calcule le SHA-256, dépose dans `bronze/` |
| `job-verify-duckdb.yaml` | `agb-verify-duckdb` | `python:3.12-slim` + DuckDB | relit les CSV bronze et la couche gold, recalcule 3 résultats, sort en erreur si écart |

## Pré-requis créés par `run_all.sh` (étape 1)
- ConfigMap `agb-s3-config` : endpoint S3, région, bucket.
- Secret `agb-s3-credentials` : identifiants S3 temporaires du service (à régénérer après redémarrage du service).
- ConfigMap `agb-verify-code` : `common.py` et `04_verify_duckdb.py` montés dans `/app`.

## Ressources
Le quota du namespace est de 4 CPU / 4 Gi en limites mais 1 Gi de mémoire en requests au total. Les Jobs demandent donc peu (64 à 256 Mi) et ont des limites explicites (CPU et mémoire), sinon le quota refuse la création des pods.

## Commandes utiles
```bash
kubectl get jobs,pods -l app=bigdata-project
kubectl logs job/agb-ingest-bronze --all-containers --timestamps
kubectl logs job/agb-verify-duckdb --timestamps
# relancer un seul Job
kubectl delete job agb-verify-duckdb --ignore-not-found && kubectl apply -f k8s/job-verify-duckdb.yaml
```
Les Jobs sont supprimés automatiquement 24 h après la fin (`ttlSecondsAfterFinished: 86400`).
