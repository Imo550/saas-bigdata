"""Generateur de commandes (flux "orders").

  python3 producer/producer.py --mode file  --n 50000    -> data/orders_history.jsonl
  python3 producer/producer.py --mode kafka --rate 20    -> topic Kafka "orders" (Ctrl+C pour arreter)

Chaque commande suit un cycle de vie : CREATED -> PICKED_UP -> DELIVERED, ou CREATED -> CANCELLED.
Un evenement a deux dates :
  - event_time : quand il s'est produit (ecrit dans le JSON) ;
  - arrivee    : quand il est recu (determine sa position dans le fichier ou dans Kafka).
Environ 5 % des evenements arrivent en retard (1 a 15 min) et 2 % sont envoyes deux fois.
"""
import argparse
import heapq
import json
import os
import random
import time
from datetime import datetime, timezone

DOSSIER = os.path.dirname(os.path.abspath(__file__))
TAUX_RETARD, TAUX_DOUBLON, TAUX_ANNULATION = 0.05, 0.02, 0.12
EVENEMENTS_PAR_COMMANDE = (3 - TAUX_ANNULATION) * (1 + TAUX_DOUBLON)

CODES = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TAN",
         "Fes": "FES", "Agadir": "AGA", "Meknes": "MEK", "Oujda": "OUJ"}
PRIX_MOYEN = {"sushi": 90, "marocain": 65, "burger": 55, "pizza": 60, "tacos": 40, "patisserie": 35}
LIVREURS_PAR_VILLE = 15

# Durees en secondes. En direct tout est plus court, pour voir des resultats rapidement.
DUREES = {
    "file":  {"prise": (480, 1500), "livraison": (300, 2100), "cycle": 8 * 3600, "service": 4 * 3600},
    "kafka": {"prise": (20, 90),    "livraison": (60, 240),   "cycle": 24 * 60,  "service": 10 * 60},
}
# Poids de chaque heure de la journee (pics au dejeuner et au diner)
POIDS_HEURES = [2, 1, 0, 0, 0, 0, 0, 1, 2, 3, 4, 8, 14, 13, 8, 4, 4, 5, 8, 13, 15, 13, 8, 4]


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def charger_restaurants():
    with open(os.path.join(DOSSIER, "restaurants.json"), encoding="utf-8") as f:
        restaurants = [json.loads(ligne) for ligne in f if ligne.strip()]
    # Quelques restaurants sont beaucoup plus populaires que les autres
    tirage = random.Random(7)
    poids = [tirage.paretovariate(2.6) * (1.6 if r["city"] == "Casablanca" else 1) for r in restaurants]
    return restaurants, poids


def livreur_en_service(rng, ville, t, d):
    """Choisit un livreur de la ville qui est dans sa periode de service a l'instant t."""
    actifs = [k for k in range(1, LIVREURS_PAR_VILLE + 1)
              if (t + k * d["cycle"] / LIVREURS_PAR_VILLE) % d["cycle"] < d["service"]]
    return f"L-{CODES[ville]}-{rng.choice(actifs):02d}"


def creer_commande(rng, t0, restaurants, poids, d):
    """Renvoie la liste [(arrivee, evenement)] d'une commande creee a l'instant t0."""
    r = rng.choices(restaurants, poids)[0]
    articles = rng.choices([1, 2, 3, 4, 5, 6], [30, 32, 18, 11, 6, 3])[0]
    base = {
        "order_id": None,
        "restaurant_id": r["restaurant_id"],
        "customer_id": f"C-{rng.randint(1, 20000):05d}",
        "city": r["city"],
        "status": None,
        "amount_mad": round(articles * PRIX_MOYEN[r["category"]] * rng.uniform(0.7, 1.3) + 12, 2),
        "items_count": articles,
        "distance_km": round(min(0.3 + rng.expovariate(1 / 3.2), 15), 1),
        "courier_id": livreur_en_service(rng, r["city"], t0, d),
        "event_time": None,
    }
    prise = t0 + rng.uniform(*d["prise"])
    if rng.random() < TAUX_ANNULATION:
        etapes = [("CREATED", t0), ("CANCELLED", prise)]
    else:
        etapes = [("CREATED", t0), ("PICKED_UP", prise), ("DELIVERED", prise + rng.uniform(*d["livraison"]))]

    sortie = []
    for statut, t in etapes:
        evenement = {**base, "status": statut, "event_time": iso(t)}
        arrivee = t + (rng.uniform(60, 900) if rng.random() < TAUX_RETARD else rng.uniform(0, 2))
        sortie.append((arrivee, evenement))
        if rng.random() < TAUX_DOUBLON:
            sortie.append((arrivee + rng.uniform(1, 60), evenement))
    return sortie


def mode_file(n, chemin, seed):
    """Historique de n evenements repartis sur 7 jours (9 au 15 novembre 2026)."""
    rng, d = random.Random(seed), DUREES["file"]
    restaurants, poids = charger_restaurants()
    debut = datetime(2026, 11, 9, tzinfo=timezone.utc).timestamp()

    commandes, total = [], 0
    while total < n:
        t0 = (debut + rng.randrange(7) * 86400
              + rng.choices(range(24), POIDS_HEURES)[0] * 3600 + rng.uniform(0, 3600))
        evenements = creer_commande(rng, t0, restaurants, poids, d)
        commandes.append((t0, evenements))
        total += len(evenements)

    commandes.sort(key=lambda c: c[0])
    tous = []
    for numero, (_, evenements) in enumerate(commandes, start=1):
        for arrivee, e in evenements:
            tous.append((arrivee, len(tous), {**e, "order_id": f"ORD-{numero:07d}"}))
    tous.sort()                                   # ordre d'arrivee, pas ordre des event_time

    os.makedirs(os.path.dirname(chemin) or ".", exist_ok=True)
    with open(chemin, "w", encoding="utf-8") as f:
        for _, _, e in tous[:n]:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    print(f"{n} evenements ({len(commandes)} commandes) ecrits dans {chemin}")


def mode_kafka(rate, serveur, topic):
    """Envoie en continu environ `rate` evenements par seconde."""
    from kafka import KafkaProducer

    producteur = KafkaProducer(
        bootstrap_servers=serveur, acks="all", linger_ms=50,
        key_serializer=str.encode,
        value_serializer=lambda e: json.dumps(e, ensure_ascii=False).encode("utf-8"),
    )
    rng, d = random.Random(), DUREES["kafka"]
    restaurants, poids = charger_restaurants()
    depart = time.time()
    # Numero base sur l'heure : deux lancements ne reutilisent jamais le meme order_id
    numero = int(depart * 100)
    # On simule aussi les 20 minutes precedentes, pour avoir des retards des le debut
    prochaine_commande = depart - 1200
    attente, ordre, envoyes, dernier_affichage = [], 0, 0, depart
    print(f"Envoi vers {topic} ({serveur}), environ {rate} evenements/s. Ctrl+C pour arreter.")
    try:
        while True:
            maintenant = time.time()
            while prochaine_commande <= maintenant:
                numero += 1
                for arrivee, e in creer_commande(rng, prochaine_commande, restaurants, poids, d):
                    if arrivee >= depart:
                        ordre += 1
                        heapq.heappush(attente, (arrivee, ordre, {**e, "order_id": f"ORD-{numero}"}))
                prochaine_commande += rng.expovariate(rate / EVENEMENTS_PAR_COMMANDE)
            while attente and attente[0][0] <= maintenant:
                _, _, e = heapq.heappop(attente)
                # Cle = order_id : les evenements d'une commande vont dans la meme partition
                producteur.send(topic, key=e["order_id"], value=e)
                envoyes += 1
            if maintenant - dernier_affichage >= 10:
                print(f"{envoyes} evenements envoyes ({envoyes / (maintenant - depart):.1f}/s)", flush=True)
                dernier_affichage = maintenant
            time.sleep(0.05)
    except KeyboardInterrupt:
        pass
    finally:
        producteur.flush()
        producteur.close()
        print(f"Arret. Total envoye : {envoyes} evenements.")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Generateur de commandes")
    p.add_argument("--mode", choices=["file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000, help="nombre d'evenements (mode file)")
    p.add_argument("--output", default="data/orders_history.jsonl")
    p.add_argument("--seed", type=int, default=42, help="meme seed = meme fichier")
    p.add_argument("--rate", type=float, default=20, help="evenements par seconde (mode kafka)")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--topic", default="orders")
    a = p.parse_args()
    if a.mode == "file":
        mode_file(a.n, a.output, a.seed)
    else:
        mode_kafka(a.rate, a.bootstrap, a.topic)
