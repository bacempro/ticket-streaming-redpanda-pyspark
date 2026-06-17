import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer


BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC_NAME = os.getenv("TOPIC_NAME", "client_tickets")
PRODUCER_INTERVAL_SECONDS = float(os.getenv("PRODUCER_INTERVAL_SECONDS", "1"))


REQUESTS_BY_TYPE = {
    "technical": [
        "Impossible de se connecter à la plateforme",
        "Erreur lors du telechargement d'un fichier",
        "L'application plante au demarrage",
        "Le mot de passe ne fonctionne plus",
    ],
    "billing": [
        "Question sur une facture",
        "Demande de remboursement",
        "Montant facture incorrect",
        "Paiement refuse",
    ],
    "account": [
        "Modification des informations du compte",
        "Suppression du compte",
        "Changement d'adresse email",
        "Probleme de verification du compte",
    ],
    "delivery": [
        "Commande non recue",
        "Retard de livraison",
        "Colis endommage",
        "Suivi de commande indisponible",
    ],
}

PRIORITIES = ["low", "medium", "high", "urgent"]


def build_ticket():
    request_type = random.choice(list(REQUESTS_BY_TYPE.keys()))
    request_text = random.choice(REQUESTS_BY_TYPE[request_type])

    ticket = {
        "ticket_id": str(uuid.uuid4()),
        "client_id": random.randint(1000, 9999),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "request": request_text,
        "request_type": request_type,
        "priority": random.choices(
            PRIORITIES,
            weights=[0.35, 0.35, 0.20, 0.10],
            k=1
        )[0],
    }
    return ticket


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )

    print(f"Sending tickets to topic '{TOPIC_NAME}' on {BOOTSTRAP_SERVERS}...")

    try:
        while True:
            ticket = build_ticket()

            producer.send(
                TOPIC_NAME,
                key=ticket["ticket_id"],
                value=ticket,
            )
            producer.flush()

            print(ticket)
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nProducer stopped by user.")

    finally:
        producer.close()


if __name__ == "__main__":
    main()