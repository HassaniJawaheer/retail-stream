# RetailStream

RetailStream est un projet de Data Engineering consacré aux événements e-commerce et supply chain. Un catalogue PostgreSQL alimente une simulation de commandes, réservations et réapprovisionnements. Kafka transporte les événements ; Spark les valide et produit les indicateurs consultables dans Streamlit.

## Architecture

```mermaid
flowchart TD
    CLI[Simulation de commandes] --> OPS[Python : opérations métier]
    WORKER[Worker : expéditions, annulations, expirations, réceptions] --> OPS
    OPS --> DB[(PostgreSQL : catalogue, stocks, commandes et outbox)]
    DB --> RELAY[Relais outbox]
    RELAY --> RAW[Kafka : orders.raw et inventory.events]
    RAW --> CHECK[Spark : validation par catégorie]
    CHECK --> VALID[Kafka : orders.valid et inventory.valid]
    CHECK --> INVALID[Kafka : orders.invalid et inventory.invalid]
    VALID --> BUSINESS[Spark : projections et métriques de stock]
    BUSINESS --> RESULTS[(PostgreSQL : résultats analytiques)]
    VALID -->|orders.valid uniquement| DEDUP[Spark : déduplication avec watermark]
    DEDUP --> PARQUET[Parquet intermédiaires]
    PARQUET --> WINDOWS[Spark : fenêtres de commandes avec watermark]
    WINDOWS --> RESULTS
    RESULTS --> DASH[Dashboard Streamlit]
    DB -->|Stock opérationnel et publications en attente| DASH
```

Les topics portent le préfixe `retail.`. Les données métier et analytiques partagent la même base PostgreSQL, dans des tables distinctes. L’outbox est enregistrée dans la même transaction que l’opération métier.

Les stocks restent traités sans limite de retard. Les indicateurs de commandes utilisent des fenêtres d’une minute et un watermark de deux minutes : les événements trop tardifs peuvent en être exclus.

## Prérequis

- Python 3.11 et uv ;
- Java 17 ;
- Docker et Docker Compose ;
- ports locaux 9092 et 5433 disponibles.

Versions utilisées : Kafka 4.1.0, PySpark 4.0.1 et confluent-kafka 2.12.0, PostgreSQL 17.6, psycopg 3.2.12 et Streamlit 1.50.0.
Kafka est lancé avec Docker ; les dépendances Python sont installées avec uv.

## Installation et lancement

Depuis la racine du dépôt, préparer l’environnement et lancer tous les traitements :

```bash
bash scripts/start.sh
```

Ouvrir http://127.0.0.1:8501. Dans un autre terminal, générer des commandes :

```bash
bash scripts/run.sh simulate --count 20 --rate 2
```

Les logs sont dans `.state/logs/`. `Ctrl+C` arrête les traitements ; `docker compose stop` arrête ensuite Kafka et PostgreSQL sans supprimer leurs données. Ne pas lancer les mêmes traitements séparément pendant le lancement global.

Pour préparer seulement l’environnement : `bash scripts/setup.sh`.
Pour lancer un composant seul : `bash scripts/run.sh validation` (ou `analytics`, `windows`, `outbox`, `worker`, `dashboard`).

Le lancement global espace les démarrages de trois secondes, sans garantir que Spark soit déjà prêt. Kafka conserve les événements en attendant. Délai configurable : `START_DELAY_SECONDS=5 bash scripts/start.sh`.

## Événements

Les événements décrivent les commandes, réservations, refus, expéditions et mouvements de stock. Le catalogue initial contient 16 produits fictifs ; Best Buy sera intégré ultérieurement.

Le [guide catalogue et stocks](docs/catalogue-et-stocks.md) décrit le contrat produit, les garanties de reprise, les essais manuels et la transition depuis le parcours historique.