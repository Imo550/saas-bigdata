# Partie 5 — Pipeline de production Spark–Kafka

## Architecture

```
Kafka (orders) ─┬→ copie fidèle ──────────────→ Bronze (JSON)
                └→ nettoyage + enrichissement → Silver (Parquet) → KPI par fenêtre → Gold (Delta Lake)
```

La couche Silver est nettoyée une seule fois. Les trois calculs par fenêtre la lisent ensuite comme un flux. Chaque requête a son propre checkpoint.

## Dédoublonnage

Le sujet propose `dropDuplicates(["order_id", "status"])` avec un watermark. Comme `event_time` ne fait pas partie des clés, Spark ne pourrait jamais les oublier et la mémoire grandirait sans limite. Nous utilisons `dropDuplicatesWithinWatermark(["order_id", "status"])`, ajouté dans Spark 3.5 : les clés sont les mêmes, mais elles sont supprimées une fois le watermark dépassé.

Un événement en retard de plus de 10 minutes n'entre pas dans Silver. Il reste disponible dans Bronze et peut être retraité.

Le watermark n'avance qu'une fois par micro-batch. Pendant le rattrapage, un micro-batch de 5 000 messages couvre environ 4 minutes : la limite réelle est donc plus tolérante, et seulement 28 événements ont été ignorés sur 69 978.

## Les trois fenêtres

| Fenêtre | Définition | Indicateur |
|---|---|---|
| Tumbling | 10 minutes, sans chevauchement | Commandes, livraisons et CA par ville (Gold) |
| Sliding | 10 minutes, toutes les 5 minutes | Taux d'annulation par ville |
| Session | Se ferme après 5 minutes sans activité | Durée de travail d'un livreur |

- Une commande appartient à une seule fenêtre tumbling, mais à deux fenêtres sliding.
- Taux d'annulation = annulées / (annulées + livrées). Le générateur annule 12 % des commandes. Le taux mesuré peut être un peu plus élevé, car une annulation arrive plus vite qu'une livraison.
- La durée d'une session va du premier au dernier événement, sans compter les 5 minutes d'attente.

Captures : `captures/p5_glissante.png`, `captures/p5_sessions.png`

## Table Gold en Delta Lake

Chaque micro-batch fait un `MERGE` sur la clé (ville, début de fenêtre) : une fenêtre connue est mise à jour, une nouvelle est ajoutée. `DESCRIBE HISTORY` montre une version par écriture (`captures/p5_history.png`).

**Contrôle Gold / Silver.** Une première version donnait un écart de 2 079,79 MAD sur 9 millions (0,02 %). Gold utilisait le même watermark de 10 minutes que Silver. Or, quand Gold attend de nouvelles données, son watermark avance un peu plus vite que celui de Silver, et il refusait quelques retards que Silver avait acceptés. Avec un watermark de 20 minutes pour Gold, les deux totaux sont identiques. Gold a pu être recalculée entièrement à partir de Silver : c'est l'intérêt de séparer les couches.

Delta ajoute au Parquet un journal des transactions. Un lecteur ne voit jamais une écriture incomplète, et on peut relire une version précédente.

## Reprise après arrêt

Nous avons arrêté le pipeline, laissé le producteur tourner environ 2 minutes, puis redémarré.

| | Avant l'arrêt | Pendant l'arrêt | Après la reprise |
|---|---:|---:|---:|
| Dernier micro-batch validé | 8 | 8 | 13 |
| Messages lus jusqu'au checkpoint | 44 985 | 44 985 | 69 978 |
| Messages en attente dans Kafka (lag) | 74 021 | 77 075 | 61 860 |
| Doublons retirés | 819 | 819 | 1 302 |
| Ignorés par le watermark | 18 | 18 | 28 |
| Lignes dans Silver | 44 148 | 44 148 | 68 648 |
| Doublons dans Silver | 0 | 0 | 0 |
| Pertes non expliquées | 0 | 0 | 0 |

Le compte est exact : 69 978 − 1 302 − 28 = 68 648 lignes. Pendant l'arrêt, 3 054 messages se sont ajoutés dans Kafka sans être perdus. Au redémarrage, Silver a repris au micro-batch 9, à partir des offsets enregistrés (`captures/p5_avant.png`, `p5_pendant.png`, `p5_reprise.png`, `p5_apres.png`).

Contrôle final, après plusieurs arrêts et reprises (micro-batch 127) : 343 813 messages − 6 608 doublons − 1 500 retards = **335 705 lignes**, soit exactement le contenu de Silver. Le plus petit retard ignoré est de 10,2 minutes, ce qui confirme la limite de 10 minutes. Le CA est identique dans Gold et dans Silver : 15 419 105,31 MAD (`captures/p5_final.png`).

Pendant le test d'arrêt, le lag est élevé parce que le pipeline a été lancé longtemps après le producteur : il était encore en train de rattraper l'historique du topic.

**Comparaison avec `kafka-consumer-groups.sh`.** Spark n'apparaît pas dans cette commande : il enregistre ses offsets dans son checkpoint, pas dans Kafka. Nous avons donc créé un consommateur classique, `groupe-temoin`, pour comparer (`captures/p5_consumer_groups.png`).

| | Consumer group Kafka | Structured Streaming |
|---|---|---|
| Offsets enregistrés dans | Le topic interne `__consumer_offsets` | `checkpoints/.../offsets` sur MinIO |
| Partage des partitions | Fait par Kafka entre les consommateurs | Fait par Spark entre ses tâches |
| Lien avec le résultat écrit | Aucun, à gérer soi-même | Offsets, état et sortie avancent ensemble |

## Comment le pipeline garantit l'exactly-once

1. **Source rejouable** : Kafka garde les messages. On peut relire exactement les mêmes offsets.
2. **Checkpoint** : Spark écrit les offsets d'un micro-batch **avant** de le traiter (`offsets/`), et une validation **après** (`commits/`). En cas de panne entre les deux, il refait le même micro-batch.
3. **Sink idempotent ou transactionnel** : refaire un micro-batch ne change pas le résultat.
   - Silver : le journal `_spark_metadata` liste les fichiers validés pour chaque micro-batch.
   - Gold : le `MERGE` remplace des totaux par les mêmes totaux, dans une transaction Delta.

Les trois éléments sont nécessaires. **Le sink console** n'offre pas cette garantie : un affichage ne peut être ni annulé ni reconnu. Après une panne, un même micro-batch peut être affiché deux fois.

**Limite :** l'exactly-once concerne le chemin de Kafka jusqu'à Gold. Un message envoyé deux fois par le producteur reste deux messages pour Kafka, d'où le dédoublonnage.

## Performances

| Mesure | Valeur |
|---|---:|
| Débit en régime normal | environ 20 événements/s (débit du producteur) |
| Débit en rattrapage (Silver) | plus de 3 000 messages/s (5 000 messages en 1,3 à 1,6 s) |
| Attente dans Kafka, médiane | 5,1 s |
| Attente dans Kafka, 95ᵉ centile | 9,8 s |

L'attente dépend surtout de l'intervalle entre deux micro-batches (10 secondes pour cette mesure). Un intervalle plus court la réduirait, mais créerait plus de petits fichiers.
