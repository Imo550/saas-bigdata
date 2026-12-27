# Partie 6 — Graphes avec GraphFrames et GraphX

## Modèle

| | Colonnes | Valeurs |
|---|---|---|
| **Sommets** (254) | `id`, `tenant_id`, `type`, `code`, `nom` | 140 utilisateurs, 26 rôles, 88 ressources |
| **Arêtes** (728) | `src`, `dst`, `relation`, `nb`, `tenant_id` | 194 `HAS_ROLE`, 112 `CAN_ACCESS`, 422 `ACCESSED` |

`HAS_ROLE` relie un utilisateur à un rôle, `CAN_ACCESS` un rôle à une ressource (un droit), et `ACCESSED` un utilisateur à une ressource (un accès réel).

Les données sont simulées pour 4 entreprises : atlas, rif, souss et oasis. Le même code (`U-001`) existe dans plusieurs entreprises, pour 71 codes au total. L'identifiant contient donc le tenant, par exemple `atlas:user:U-001`, pour qu'aucun sommet ne soit fusionné par erreur (`captures/p6_modele.png`).

## GraphFrames : isolation, motifs et degrés

**Isolation.** Le motif `(a)-[e]->(b)` avec `a.tenant_id != b.tenant_id` trouve **2 liens inter-tenant** (`captures/p6_isolation.png`). Ils sont mis de côté, et le contrôle refait sur les 726 arêtes restantes donne 0.

**Motif.** `find("(u)-[h]->(r); (r)-[c]->(s)")` trouve **727 chaînes** utilisateur → rôle → ressource (`captures/p6_motif.png`).

**Degrés.** `rif:resource:S-001` est la ressource la plus reliée (33 liens entrants). `atlas:user:U-007` cumule 6 rôles, contre 3 au maximum pour les autres.

## GraphX : résultats par tenant

GraphX exige un `VertexId` de type `Long`. Les identifiants sont triés puis numérotés avec `zipWithIndex`, ce qui donne des numéros uniques et stables. Un graphe séparé est construit pour chaque entreprise (`captures/p6_graphx.png`).

| Tenant | Sommets | Arêtes | Composantes | PageRank le plus élevé |
|---|---:|---:|---:|---|
| atlas | 98 | 293 | 5 | `resource:S-001` (4,98) |
| rif | 71 | 229 | 7 | `resource:S-001` (5,36) |
| souss | 51 | 136 | 9 | `resource:S-017` (3,89) |
| oasis | 34 | 68 | 5 | `resource:S-002` (2,45) |

Les petites composantes sont surtout des ressources qu'aucun rôle n'ouvre. Oasis a aussi une équipe « labo » de 6 sommets, séparée du reste (`captures/p6_sous_graphe.png`).

Les ressources ont un PageRank élevé parce que les liens vont vers elles. C'est un **indicateur de position dans le graphe**, pas une preuve d'accès frauduleux.

## Comparaison

| | GraphFrames | GraphX |
|---|---|---|
| Langage et données | PySpark, DataFrames | Scala, RDD |
| Identifiants | Texte | `Long` obligatoire |
| Recherche de motifs | Oui, avec `find()` | Non, à programmer |
| Optimisation Catalyst | Oui | Non |
| Installation | Package à ajouter | Inclus dans Spark |

**Résultats** : les 254 degrés sont identiques, l'écart maximal de PageRank est nul à 6 décimales, et les composantes correspondent une à une (`captures/p6_comparaison.png`).

| Temps total, 4 tenants | GraphFrames | GraphX |
|---|---:|---:|
| Degrés | 1,17 s | 0,55 s |
| Composantes connexes | 35,49 s | 4,99 s |
| PageRank | 8,03 s | 4,21 s |

GraphFrames est plus lent pour les composantes connexes : son algorithme enchaîne des jointures et écrit des checkpoints, ce qui est coûteux sur un petit graphe. Avec 254 sommets, ces temps mesurent surtout le lancement des tâches et ne permettent pas de conclure pour un grand graphe.

## Anomalies

| Règle et seuil | Cas trouvé |
|---|---|
| Cumul de rôles (≥ 5) | `atlas:user:U-007` : 6 rôles |
| Concentration d'accès (≥ 80 % des utilisateurs) | `rif:resource:S-001` : 40 utilisateurs sur 40 |
| Lien inter-tenant (≥ 1) | `souss:user:U-005` a le rôle admin d'atlas |
| Lien inter-tenant (≥ 1) | `rif:user:U-010` a lu une ressource d'oasis |
| Accès sans droit | `atlas:user:U-021` : 14 accès à `S-002` sans rôle correspondant |
| Compte sans rôle | `souss:user:U-012` |

Les 6 cas ajoutés volontairement sont retrouvés, sans fausse alerte. Ce score est favorable, car les seuils ont été choisis en connaissant les données. Sur des données réelles, ils devraient être réglés avec l'entreprise, et chaque alerte vérifiée par une personne.

**Isolation des exports**, vérifiée séparément : aucun dossier `tenant_id=...` ne contient de ligne d'une autre entreprise (`captures/p6_isolation_exports.png`).

## Exports et versions

Les résultats sont en Parquet dans `lake/gold/graph_analysis/`, avec un dossier par tenant. `indicateurs_json` contient les chiffres à afficher dans le tableau de bord Next.js.

| Spark | Scala | Java | GraphFrames |
|---|---|---|---|
| 3.5.8 | 2.12 | 17 | 0.10.1 (`io.graphframes:graphframes-spark3_2.12`) |

Le package GraphFrames est ajouté dans le `Dockerfile` avec `--packages`. Le suffixe `_2.12` doit correspondre à la version de Scala de Spark. Le code GraphX se lance avec `spark-shell -i graphes/partie6_graphx.scala`.
