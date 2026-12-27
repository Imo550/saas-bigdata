# Partie 3 — Spark SQL et DataFrames

## Résultats

Le CA par ville calculé avec un DataFrame, avec SQL et avec les RDD (Partie 2) est identique : **2 303 593,99 MAD**.

CA par catégorie et par ville, après jointure avec les restaurants (5 premières combinaisons) :

| Catégorie | Ville | CA (MAD) | Livraisons |
|---|---|---:|---:|
| Pizza | Casablanca | 259 058,21 | 1 669 |
| Sushi | Casablanca | 189 207,47 | 839 |
| Tacos | Casablanca | 181 806,97 | 1 692 |
| Marocain | Casablanca | 171 157,30 | 1 016 |
| Burger | Casablanca | 96 496,49 | 699 |

Les tacos ont le plus de livraisons à Casablanca, mais un CA plus faible que les pizzas et les sushis, car leur prix moyen est plus bas.

## Couche Silver

Le nettoyage ramène l'historique de 50 000 à **48 968 lignes** : 1 032 doublons (même `order_id` et même `status`) sont supprimés. Le CA sans doublons est de **2 255 128,34 MAD**. Les fichiers Parquet sont dans `lake/silver/orders_history/`, avec un dossier par ville (`captures/p3_silver.png`). Une requête sur une seule ville ne lit que son dossier (*partition pruning*).

## UDF ou fonction native

Les deux versions de `distance_band` donnent le même résultat sur toutes les lignes. Sur 2 millions de lignes :

| Version | Temps |
|---|---:|
| UDF Python | 1,06 s |
| `when` / `otherwise` | 0,12 s |

La version native est plus rapide, car les données restent dans la JVM et le calcul est compilé avec le reste de la requête. Avec l'UDF, chaque valeur est envoyée à un processus Python puis renvoyée (étape `BatchEvalPython` du plan), et Catalyst ne peut pas optimiser son contenu.

## Lecture de `explain(True)`

Capture : `captures/p3_explain.png`

- **Plan logique** : il suit l'ordre écrit, c'est-à-dire la jointure, puis le filtre `status = DELIVERED`, puis l'agrégation.
- **Plan optimisé par Catalyst** : le filtre passe **avant** la jointure (*predicate pushdown*). Seules les colonnes utiles sont conservées (*column pruning*) : 3 colonnes de commandes sur 10 et 2 colonnes de restaurants sur 6.
- **Plan physique** : la jointure utilise **BroadcastHashJoin**. La table des restaurants (27 Ko) est sous le seuil de 10 Mo, donc Spark la copie sur chaque executor. Les commandes ne sont pas redistribuées pour la jointure. Le seul `Exchange` par hachage vient du `groupBy`.

En désactivant le broadcast, Spark choisit **SortMergeJoin** : les deux tables sont redistribuées puis triées par `restaurant_id`, soit deux shuffles de plus. Cette stratégie convient à deux grandes tables.

## RDD, DataFrame et Dataset

| | RDD | DataFrame | Dataset |
|---|---|---|---|
| Données | Objets quelconques | Lignes avec colonnes nommées | Objets typés avec un schéma |
| Typage | Vérifié à la compilation en Scala, à l'exécution en Python | Colonnes vérifiées à l'analyse de la requête | Vérifié à la compilation |
| Catalyst | Non | Oui | Oui, sauf dans les fonctions lambda |
| Tungsten | Non | Oui | Oui, avec un coût de conversion en objets |
| Langages | Python, Scala, Java | Python, Scala, Java, R | Scala et Java seulement |
| Usage | Contrôle fin, données non structurées | Choix par défaut | Code métier typé en Scala |

**Catalyst** réécrit la requête et choisit les algorithmes. **Tungsten** gère la mémoire sous forme binaire compacte et génère du code compilé.

Temps mesurés pour le CA par ville (médiane de 5 essais, même session) :

| Méthode | Temps |
|---|---:|
| RDD (JSON) | 0,53 s |
| DataFrame (JSON) | 0,33 s |
| SQL (JSON) | 0,22 s |
| DataFrame (Parquet) | 0,46 s |

Le DataFrame et le SQL ont des temps proches, car ils produisent le même plan. Le RDD fait passer chaque ligne par Python, sans optimisation.

**Limite :** avec 50 000 lignes, une grande partie du temps sert à lancer les tâches. Parquet n'apporte donc pas forcément de gain visible ici : son avantage apparaît sur de gros volumes et quand on lit peu de colonnes. La spécificité des Datasets ne peut pas être mesurée en PySpark.
