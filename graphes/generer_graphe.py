"""Partie 6, etape 1 : genere le graphe utilisateurs - roles - ressources de 4 entreprises (tenants).

  python3 graphes/generer_graphe.py

Sommets : id, tenant_id, type (user, role, resource), code, nom
Aretes  : src, dst, relation, nb, tenant_id (celui de la source)
    HAS_ROLE   user -> role          CAN_ACCESS role -> resource
    ACCESSED   user -> resource      (nb = nombre d'acces reels)

Le code U-001 existe dans chaque entreprise. L'identifiant du sommet contient donc le tenant
(atlas:user:U-001) : deux entreprises ne peuvent pas partager un sommet par accident.
Des cas inhabituels sont ajoutes volontairement, pour verifier que les regles les retrouvent.
"""
import os
import random

from pyspark.sql import SparkSession

LAKE = os.environ.get("LAKE", "s3a://lake")
#           utilisateurs, roles, ressources
TENANTS = {"atlas": (60, 8, 30), "rif": (40, 7, 24), "souss": (25, 6, 20), "oasis": (12, 4, 12)}
ROLES = ["admin", "manager", "analyste", "developpeur", "support", "rh", "comptable", "lecteur"]
RESSOURCES = ["factures", "clients", "contrats", "salaires", "tickets", "rapports", "projets", "stocks",
              "sauvegardes", "journaux"]


def generer(seed=2026):
    rng, sommets, aretes = random.Random(seed), [], []
    for t, (nu, nr, ns) in TENANTS.items():
        users = [f"{t}:user:U-{i:03d}" for i in range(1, nu + 1)]
        roles = [f"{t}:role:{r}" for r in ROLES[:nr]]
        ress = [f"{t}:resource:S-{i:03d}" for i in range(1, ns + 1)]
        sommets += [(u, t, "user", u.split(":")[2], f"Utilisateur {i}") for i, u in enumerate(users, 1)]
        sommets += [(r, t, "role", r.split(":")[2], r.split(":")[2]) for r in roles]
        sommets += [(s, t, "resource", s.split(":")[2], f"{RESSOURCES[i % 10]}-{i // 10 + 1}") for i, s in enumerate(ress)]

        droits = {r: set(rng.sample(ress, ns // 2 if r.endswith("admin") else rng.randint(2, max(3, ns // 6))))
                  for r in roles}
        if t == "rif":                                    # CAS 2 : ressource ouverte a tous les roles
            for r in roles:
                droits[r].add("rif:resource:S-001")
        aretes += [(r, s, "CAN_ACCESS", 1, t) for r in roles for s in sorted(droits[r])]

        poids = [1] + [4] * (nr - 1)                      # peu d'administrateurs
        for u in users:
            if u == "souss:user:U-012":                   # CAS 6 : compte sans aucun role
                continue
            n = 6 if u == "atlas:user:U-007" else rng.choices([1, 2, 3], [65, 28, 7])[0]    # CAS 1
            siens = set()
            while len(siens) < n:
                siens.add(rng.choices(roles, poids)[0])
            aretes += [(u, r, "HAS_ROLE", 1, t) for r in sorted(siens)]
            permis = sorted(set().union(*(droits[r] for r in siens)))
            aretes += [(u, s, "ACCESSED", rng.randint(1, 40), t)
                       for s in rng.sample(permis, min(len(permis), rng.randint(2, 5)))]
            if u == "atlas:user:U-021":                   # CAS 5 : acces sans droit correspondant
                interdit = [s for s in ress if s not in permis][0]
                aretes.append((u, interdit, "ACCESSED", 14, t))

    aretes.append(("souss:user:U-005", "atlas:role:admin", "HAS_ROLE", 1, "souss"))         # CAS 3
    aretes.append(("rif:user:U-010", "oasis:resource:S-003", "ACCESSED", 9, "rif"))         # CAS 4

    # Equipe "labo" d'oasis, reliee a rien d'autre : une deuxieme composante connexe
    sommets.append(("oasis:role:labo", "oasis", "role", "labo", "labo"))
    for i in (1, 2):
        sommets.append((f"oasis:resource:LAB-{i:03d}", "oasis", "resource", f"LAB-{i:03d}", f"labo-{i}"))
        aretes.append(("oasis:role:labo", f"oasis:resource:LAB-{i:03d}", "CAN_ACCESS", 1, "oasis"))
    for i in (1, 2, 3):
        u = f"oasis:user:LAB-{i:03d}"
        sommets.append((u, "oasis", "user", f"LAB-{i:03d}", f"Chercheur {i}"))
        aretes += [(u, "oasis:role:labo", "HAS_ROLE", 1, "oasis"),
                   (u, "oasis:resource:LAB-001", "ACCESSED", rng.randint(1, 40), "oasis")]
    return sommets, aretes


if __name__ == "__main__":
    spark = SparkSession.builder.master("spark://spark-master:7077").appName("Partie6-Donnees").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    sommets, aretes = generer()
    v = spark.createDataFrame(sommets, "id string, tenant_id string, type string, code string, nom string")
    e = spark.createDataFrame(aretes, "src string, dst string, relation string, nb int, tenant_id string")
    v.coalesce(1).write.mode("overwrite").partitionBy("tenant_id").parquet(f"{LAKE}/silver/graph/vertices")
    e.coalesce(1).write.mode("overwrite").partitionBy("tenant_id").parquet(f"{LAKE}/silver/graph/edges")
    print(f"\n{len(sommets)} sommets et {len(aretes)} aretes ecrits dans {LAKE}/silver/graph/\n")
    v.groupBy("tenant_id").pivot("type").count().orderBy("tenant_id").show()
    e.groupBy("tenant_id").pivot("relation").count().orderBy("tenant_id").show()
    spark.stop()
