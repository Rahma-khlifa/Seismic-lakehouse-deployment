import pandas as pd
from kafka import KafkaProducer
import json
import time

# --- Configuration ---
KAFKA_BOOTSTRAP_SERVERS = [
    'kafka-broker-0.kafka-broker-headless.kafka.svc.cluster.local:9092',
    'kafka-broker-1.kafka-broker-headless.kafka.svc.cluster.local:9092',
    'kafka-broker-2.kafka-broker-headless.kafka.svc.cluster.local:9092'
]
KAFKA_TOPIC = 'source-data'
CSV_FILE_PATH = '/app/earthquake.csv'
DATE_COLUMN = 'datee'
# LE FORMAT CORRECT pour '1990-01-01 00:22:33'
DATE_FORMAT = '%Y-%m-%d %H:%M:%S'

# --- Fonctions ---

def create_kafka_producer(bootstrap_servers):
    """Crée et retourne un producteur Kafka."""
    print(f"Connexion au producteur Kafka sur {bootstrap_servers}...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',  # Attendre confirmation de tous les replicas disponibles
            retries=5,   # Réessayer 5 fois en cas d'échec
            max_in_flight_requests_per_connection=1,  # Garantir l'ordre
            request_timeout_ms=30000  # Timeout de 30s
        )
        print("Producteur Kafka connecté avec succès.")
        return producer
    except Exception as e:
        print(f"Erreur de connexion au producteur Kafka : {e}")
        print("Assurez-vous que 'kubectl port-forward' est bien actif dans un autre terminal.")
        return None

def process_and_send_data(producer, file_path, date_column, date_format):
    """Lit le CSV, filtre les données et les envoie à Kafka."""
    print(f"Lecture du fichier CSV : {file_path}")
    try:
        df = pd.read_csv(file_path, skipinitialspace=True)

        if date_column not in df.columns:
            print(f"Erreur critique : La colonne '{date_column}' n'existe pas.")
            return

        print(f"Conversion de la colonne '{date_column}' avec le format '{date_format}'...")
        df[date_column] = pd.to_datetime(df[date_column], format=date_format, errors='coerce')

        rows_before = len(df)
        df.dropna(subset=[date_column], inplace=True)
        rows_after = len(df)

        if rows_before > rows_after:
            print(f"{rows_before - rows_after} lignes ont été supprimées car leur format de date était invalide.")

        if df.empty:
            print("Erreur critique : Aucune ligne avec une date valide n'a été trouvée.")
            return

        # Send ALL valid rows in a single pass (no batching)
        total = len(df)
        print(f"{total} lignes valides à envoyer au topic '{KAFKA_TOPIC}' (envoi en une seule fois)...")
        for index, row in df.iterrows():
            message = row.to_dict()
            message[date_column] = message[date_column].isoformat()
            producer.send(KAFKA_TOPIC, value=message)

        producer.flush()
        print(f"Tous les {total} messages ont été envoyés avec succès.")

    except FileNotFoundError:
        print(f"Erreur : Le fichier {file_path} n'a pas été trouvé.")
    except Exception as e:
        print(f"Une erreur inattendue est survenue : {e}")

# --- Exécution principale ---
if __name__ == "__main__":
    producer = create_kafka_producer(KAFKA_BOOTSTRAP_SERVERS)
    if producer:
        process_and_send_data(producer, CSV_FILE_PATH, DATE_COLUMN, DATE_FORMAT)
        producer.close()
        print("Connexion au producteur Kafka fermée.")