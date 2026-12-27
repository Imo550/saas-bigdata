# Partie 4 — Structured Streaming depuis Kafka

## Le modèle source → transformation → sink

Structured Streaming traite un flux comme une **table infinie** : chaque événement Kafka est une nouvelle ligne ajoutée à la fin. On écrit la même requête DataFrame que sur un fichier, et Spark la met à jour à mesure que des lignes arrivent, sans tout recalculer.

| Étape | Dans notre code |
|---|---|
| **Source** | `readStream.format("kafka")`, topic `orders`, 3 partitions |
| **Transformation** | `from_json` avec le schéma de la Partie 3, puis filtre ou agrégation |
| **Sink** | Console pour la démonstration, fichiers JSON dans `lake/bronze/orders_raw/` |

La couche Bronze garde le message d'origine sans le modifier, avec sa partition et son offset. On peut donc retrouver chaque ligne dans Kafka ou refaire tout le traitement.

Captures : `captures/p4_brut.png`, `captures/p4_comptage.png`, `captures/p4_bronze.png`

## Micro-batch ou traitement continu

| | Micro-batch (utilisé ici) | Continu |
|---|---|---|
| Déclencheur | `trigger(processingTime="15 seconds")` | `trigger(continuous="1 second")` |
| Principe | Un petit job à intervalle régulier | Des tâches qui tournent en permanence |
| Latence | De 100 ms à quelques secondes | Quelques millisecondes |
| Garantie | Exactly-once possible | At-least-once |
| Agrégations | Oui | Non, seulement des opérations de type `map` et `filter` |

En mode continu, la durée indiquée est l'intervalle entre deux checkpoints, et non un délai de traitement. Ce mode est expérimental. Nous utilisons le micro-batch, car nous avons besoin d'agrégations et de l'exactly-once.

## Les trois modes de sortie

| Mode | Ce qui est écrit à chaque micro-batch | Utilisé pour |
|---|---|---|
| `append` | Seulement les nouvelles lignes, qui ne changeront plus | Flux brut et couche Bronze |
| `update` | Seulement les lignes modifiées depuis le batch précédent | Comptage par minute avec watermark |
| `complete` | Tout le tableau de résultats | Comptage par ville et par statut |

`complete` garde tous les résultats en mémoire. Cela convient à 8 villes, mais pas à des millions de clés.

## Le watermark de 10 minutes

Spark doit garder en mémoire les compteurs des périodes passées, au cas où un événement en retard arriverait. Le watermark fixe la limite :

> watermark = plus grand `event_time` déjà vu − 10 minutes

Quand le watermark dépasse la fin d'une fenêtre, Spark efface son compteur. Un événement qui arrive ensuite pour cette fenêtre est ignoré.

**Exemple tiré de nos logs** (capture `captures/p4_watermark.png`) :

- commande : `ORD-179838813995`, statut `CREATED`, Casablanca
- `event_time` : 16:12:28, arrivée dans Kafka : 16:27:11, soit 14,7 minutes de retard
- watermark affiché pour ce micro-batch : 16:16:59

La fenêtre d'une minute de cet événement se terminait avant le watermark : il n'est donc pas compté. Il en serait de même pour un livreur hors réseau pendant 15 minutes. Un retard de 5 minutes, lui, est bien pris en compte.

**Précisions :**

- Au tout début, le watermark n'existe pas encore. Dans notre micro-batch 1, deux événements de 16:13, en retard de plus de 13 minutes, ont donc été comptés. Les retards ont commencé à être ignorés à partir du micro-batch 2.
- La limite s'applique à la **fin de la fenêtre**. Avec une fenêtre de 10 minutes, un événement en retard de 15 minutes peut encore être accepté si sa fenêtre s'est terminée il y a moins de 10 minutes.
- L'événement ignoré par le calcul reste enregistré dans la couche **Bronze**.
- 10 minutes est un compromis : une valeur plus grande accepte plus de retards, mais demande plus de mémoire et retarde les résultats définitifs.
- En mode `complete`, Spark conserve tous les compteurs : le watermark n'a donc pas d'effet. C'est pourquoi la démonstration utilise `update`.
