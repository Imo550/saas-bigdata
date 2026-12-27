# Partie 2 — Traitement batch avec SparkCore (RDD)

## Résultats

Historique de 50 000 événements (9 au 15 novembre 2026), dont 15 313 à l'état `DELIVERED`.

| Ville | CA (MAD) | Livraisons | Panier moyen (MAD) |
|---|---:|---:|---:|
| Casablanca | 935 415,00 | 6 313 | 148,17 |
| Rabat | 329 079,14 | 2 238 | 147,04 |
| Marrakech | 269 266,36 | 1 728 | 155,83 |
| Tanger | 237 309,18 | 1 620 | 146,49 |
| Agadir | 176 443,91 | 1 123 | 157,12 |
| Fes | 174 766,29 | 1 109 | 157,59 |
| Meknes | 98 432,53 | 681 | 144,54 |
| Oujda | 82 881,58 | 501 | 165,43 |
| **Total** | **2 303 593,99** | **15 313** | **150,43** |

| Rang | Restaurant | Ville | Livraisons |
|---:|---|---|---:|
| 1 | Pizzeria Jasmin (R-144) | Casablanca | 478 |
| 2 | Tacos Oasis (R-074) | Casablanca | 446 |
| 3 | Maki Argan (R-172) | Casablanca | 316 |
| 4 | Riad Jasmin (R-188) | Tanger | 229 |
| 5 | Four a Bois Palmier (R-160) | Tanger | 184 |

**Limite :** l'historique contient 317 livraisons en double. Le CA réel est de 2 255 128,34 MAD, soit une surestimation de 2,15 %. Le dédoublonnage est traité dans la Partie 5.

## Transformations et actions

- **Transformations (lazy)** : `textFile`, `map`, `filter`, `mapValues`, `reduceByKey`, `aggregateByKey`. Elles construisent le plan sans lire les données.
- **Actions** : `count`, `first`, `collect`, `takeOrdered`, `countByValue`. Elles lancent un job.

Grâce à cette exécution différée, Spark connaît tout le calcul avant de commencer. Il peut enchaîner `map` et `filter` sur chaque ligne en un seul passage.

## Stages et shuffle

Capture : `captures/p2_dag.png`

Le calcul du CA par ville forme **1 job et 2 stages** :

1. lecture, parsing, filtre, création des paires `(ville, montant)` et sous-totaux locaux ;
2. réception des sous-totaux et somme finale par ville.

`reduceByKey` provoque un **shuffle** : les commandes d'une même ville sont réparties dans plusieurs partitions, et il faut les réunir pour les additionner. Les données passent alors par le disque et le réseau, ce qui en fait l'étape la plus coûteuse. C'est aussi ce qui coupe le DAG en deux stages.

`reduceByKey` limite ce coût en additionnant d'abord dans chaque partition. Avec 4 partitions et 8 villes, au plus 32 sous-totaux circulent, au lieu de 15 313 lignes avec `groupByKey`.

## Lineage et tolérance aux pannes

Le lineage garde la suite des transformations depuis le fichier source. Si un Worker tombe, ses partitions sont perdues, mais Spark sait comment les reconstruire : il relit la portion de fichier concernée dans MinIO et rejoue les transformations sur un autre Worker. Seules les partitions manquantes sont recalculées, sans avoir à répliquer les données intermédiaires.

Cela suppose que la source soit toujours disponible et que les fonctions donnent toujours le même résultat, ce qui est le cas ici.

## Temps mesuré

CA par ville sans cache (médiane de 3 mesures) : **0,41 s**.
