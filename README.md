# RetailStream

RetailStream est un projet de Data Engineering consacré aux événements e-commerce et supply chain. Un catalogue PostgreSQL alimente une simulation de commandes, réservations et réapprovisionnements. Kafka transporte les événements ; Spark les valide et produit les indicateurs consultables dans Streamlit.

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
Pour lancer un composant seul : `bash scripts/run.sh validation` (ou `analytics`, `outbox`, `worker`, `dashboard`).

Le lancement global espace les démarrages de trois secondes, sans garantir que Spark soit déjà prêt. Kafka conserve les événements en attendant. Délai configurable : `START_DELAY_SECONDS=5 bash scripts/start.sh`.

## Tests

```bash
uv run --locked pytest
uv run --locked pytest -m integration
```

## Événements

Les événements décrivent les commandes, réservations, refus, expéditions et mouvements de stock. Le catalogue initial contient 16 produits fictifs ; Best Buy sera intégré ultérieurement.

Le [guide catalogue et stocks](docs/catalogue-et-stocks.md) décrit le contrat produit, les garanties de reprise, les essais manuels et la transition depuis le parcours historique.


## Configuration et stockage

| Variable | Valeur par défaut |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` |
| `KAFKA_ORDERS_TOPIC` | `retail.orders.raw` |
| `KAFKA_VALID_TOPIC` | `retail.orders.valid` |
| `KAFKA_INVALID_TOPIC` | `retail.orders.invalid` |
| `SPARK_BUSINESS_VALIDATION_CHECKPOINT` | `.state/checkpoints/events-validation-v1` |
| `DATABASE_URL` | `postgresql://retail:retail_local@127.0.0.1:5433/retail` |
| `KAFKA_INVENTORY_TOPIC` | `retail.inventory.events` |
| `KAFKA_INVENTORY_VALID_TOPIC` | `retail.inventory.valid` |
| `KAFKA_INVENTORY_INVALID_TOPIC` | `retail.inventory.invalid` |
| `SPARK_BUSINESS_CHECKPOINT` | `.state/checkpoints/business-v2` |

Conserver les volumes PostgreSQL/Kafka et les checkpoints pour la reprise. L'outbox et le journal analytique n'ont pas encore de purge automatique.

Après mise à jour, relancer `kafka-init`. Les nouveaux checkpoints permettent le rejeu sans double comptage avec la base conservée. Si leurs chemins sont personnalisés, utiliser de nouveaux dossiers (voir le guide).
