# Référence historique de performance — Miguel IA Lucky Jet V2

**Nature de ce document :** audit descriptif des données historiques disponibles au 7 décembre 2026. Il ne constitue pas une mesure de performance du candidat V2 : les retours pickle proviennent d’un moteur historique antérieur (identifié dans les enregistrements comme `rocket_queen_v6_final_adaptive`, version 6.4), et les lignes SQLite antérieures ne possèdent pas toutes le contexte complet d’une prédiction V2.

## Sources et intégrité

- `feedback.pkl` + `feedback2.pkl` : 230 enregistrements, 230 identifiants de prédiction uniques, chargés avec un désérialiseur restreint.
- `experience_memory.pkl` + `experience_memory2.pkl` : 251 expériences, dont 53 en attente.
- `history.pkl` + `history2.pkl` : 251 entrées de suivi (235 + 16), conservées séparément des retours directionnels.
- `high_cote_observations.pkl` : 427 observations de cotes >=10x, conservées dans une mémoire distincte.
- `delay_by_mode.pkl`, `delay_engine.pkl`, `delay_memory2.pkl` et `hour_delay_memory2.pkl` : quatre fichiers de 5 octets, chacun décodé comme dictionnaire vide.
- `bot_data_2026-12-03.db` : 156 prédictions au total ; les métriques ci-dessous retiennent toutes les lignes avec un `max_cote` et une cible renseignés, y compris les retours de timing.
- Les fichiers originaux n’ont pas été modifiés. Les sources sont conservées séparément pour éviter de mélanger des périodes ou des moteurs différents.


## Empreintes des sources principales

| Fichier | Taille | SHA-256 |
|---|---:|---|
| `feedback.pkl` | 1 058 810 octets | `f4327cc8a6637d800335365fbbf9ef0e72fd828189d8e59ab8b1e4189fb38487` |
| `feedback2.pkl` | 53 648 octets | `5c1137568800e665f5da8301ad1eebc8732e5f86e857c64f472fb73ae17c42c0` |
| `experience_memory.pkl` | 463 786 octets | `c9903cf0631b8903523c0d5bebdf5b352a6bfe287ba69acf55bbb8169fac2b64` |
| `experience_memory2.pkl` | 28 619 octets | `3704bf772715774f77780ab0962996ff369159244a129503dbf407a7945294cb` |
| `history.pkl` | 37 027 octets | `fe7cd9b7d08c38a46aad78cc04827b8a743c16300aec359102dd3d4b86b7db40` |
| `history2.pkl` | 2 200 octets | `0609af7bb76f06d688331b5b65e26d95a55a02e745a20fb205da978a23a972be` |
| `high_cote_observations.pkl` | 49 562 octets | `3b0f970ce5e2e7b757f4241bc88a0fc8b33adf25db38bd9ed921a76dd0184036` |
| `bot_data_2026-12-03.db` | 196 608 octets | `f1845aa95658e35ef010def01ee15f8c2fd3e55342bd04a80b348078b5eda32f` |

## Volume exploitable

| Source | Mode | Observations avec maximum réel | Commentaire |
|---|---:|---:|---|
| `feedback.pkl` + `feedback2.pkl` | 2X-10X | 2 | Moteur historique antérieur |
| SQLite 2026-12-03 | 2X-10X | 11 | Anciennes prédictions, contexte incomplet |
| `feedback.pkl` + `feedback2.pkl` | grosse | 227 | Moteur historique antérieur |
| SQLite 2026-12-03 | grosse | 135 | Anciennes prédictions, contexte incomplet |
| `feedback.pkl` + `feedback2.pkl` | ultra | 1 | Moteur historique antérieur |
| SQLite 2026-12-03 | ultra | 3 | Anciennes prédictions, contexte incomplet |

Les deux fichiers de feedback réunis comprennent 230 enregistrements. Après exclusion des feedbacks de timing (`early`/`late`), les volumes directionnels sont de 196 pour Grosse Côte, 2 pour 2X-10X et 0 pour Ultra. Les deux fichiers d’expérience réunis contiennent 251 expériences : 198 résolues et 53 en attente. Les 14 enregistrements de `feedback2.pkl` ont des identifiants de prédiction distincts de `feedback.pkl`; les fichiers `feedback_samples2.pkl` et `experience_memory2.pkl` contiennent des vues/compléments des mêmes périodes et ne sont pas ajoutés une seconde fois aux retours directionnels.

## Taux empiriques observés dans les feedbacks historiques réunis

Les taux ci-dessous sont calculés directement sur tous les maxima réels renseignés, y compris les retours de timing, sans réutiliser l’étiquette Gain/Perte pour définir la réussite des seuils. Les intervalles sont des intervalles de Wilson à 95 %. Les résultats supérieurs ou égaux à 10x sont conservés pour mesurer les seuils 10x et supérieurs ; ils ne sont pas mélangés à la distribution ordinaire inférieure à 10x.

| Mode | Seuil | Atteints / retours | Taux observé | IC Wilson 95 % | Brier baseline walk-forward | Évaluations walk-forward |
|---|---:|---:|---:|---:|---:|---:|
| 2X-10X | 2x | 2/2 | 100.0 % | 34.2–100 % | — | 0 |
| 2X-10X | 5x | 2/2 | 100.0 % | 34.2–100 % | — | 0 |
| 2X-10X | 10x | 2/2 | 100.0 % | 34.2–100 % | — | 0 |
| grosse | 2x | 227/227 | 100.0 % | 98.3–100 % | 0.0 | 222 |
| grosse | 5x | 208/227 | 91.6 % | 87.3–94.6 % | 0.0801 | 222 |
| grosse | 10x | 161/227 | 70.9 % | 64.7–76.4 % | 0.2148 | 222 |
| grosse | 25x | 60/227 | 26.4 % | 21.1–32.5 % | 0.1969 | 222 |
| grosse | 30x | 51/227 | 22.5 % | 17.5–28.3 % | 0.1758 | 222 |
| ultra | 2x | 1/1 | 100.0 % | 20.7–100 % | — | 0 |
| ultra | 5x | 1/1 | 100.0 % | 20.7–100 % | — | 0 |
| ultra | 10x | 1/1 | 100.0 % | 20.7–100 % | — | 0 |
| ultra | 25x | 1/1 | 100.0 % | 20.7–100 % | — | 0 |
| ultra | 30x | 1/1 | 100.0 % | 20.7–100 % | — | 0 |
| ultra | 100x | 0/1 | 0.0 % | 0–79.3 % | — | 0 |

## Taux empiriques observés dans la base SQLite du 3 décembre

Cette base est une source historique distincte. Elle est rapportée séparément et ne doit pas être additionnée aux fichiers pickle sans preuve de déduplication et d’identité des prédictions.

| Mode | Seuil | Atteints / retours | Taux observé | IC Wilson 95 % | Brier baseline walk-forward | Évaluations walk-forward |
|---|---:|---:|---:|---:|---:|---:|
| 2X-10X | 2x | 11/11 | 100.0 % | 74.1–100 % | 0.0 | 6 |
| 2X-10X | 5x | 4/11 | 36.4 % | 15.2–64.6 % | 0.2564 | 6 |
| 2X-10X | 10x | 0/11 | 0.0 % | 0.0–25.9 % | 0.0 | 6 |
| grosse | 2x | 135/135 | 100.0 % | 97.2–100 % | 0.0 | 130 |
| grosse | 5x | 117/135 | 86.7 % | 79.9–91.4 % | 0.1141 | 130 |
| grosse | 10x | 82/135 | 60.7 % | 52.3–68.6 % | 0.2484 | 130 |
| grosse | 25x | 37/135 | 27.4 % | 20.6–35.5 % | 0.2139 | 130 |
| grosse | 30x | 32/135 | 23.7 % | 17.3–31.5 % | 0.194 | 130 |
| ultra | 2x | 3/3 | 100.0 % | 43.8–100 % | — | 0 |
| ultra | 5x | 2/3 | 66.7 % | 20.8–93.9 % | — | 0 |
| ultra | 10x | 2/3 | 66.7 % | 20.8–93.9 % | — | 0 |
| ultra | 25x | 1/3 | 33.3 % | 6.1–79.2 % | — | 0 |
| ultra | 30x | 0/3 | 0.0 % | 0–56.2 % | — | 0 |
| ultra | 100x | 0/3 | 0.0 % | 0–56.2 % | — | 0 |

## Atteinte des cibles historiques (maxima réels, indépendamment du feedback Gain/Perte)

| Source | Mode | Cibles atteintes / retours | Taux |
|---|---|---:|---:|
| Feedbacks pickle réunis | 2X-10X | 2/2 | 100.0 % |
| SQLite | 2X-10X | 9/11 | 81.8 % |
| Feedbacks pickle réunis | grosse | 125/227 | 55.1 % |
| SQLite | grosse | 50/135 | 37.0 % |
| Feedbacks pickle réunis | ultra | 1/1 | 100.0 % |
| SQLite | ultra | 1/3 | 33.3 % |

## Mémoire distincte des grosses cotes

- Observations archivées : 427 (toutes >=10x).
- >=25x : 174 ; >=30x : 149 ; >=100x : 50.
- Ces observations ne possèdent pas toutes un identifiant de tour ni un contexte de prédiction exploitable. Elles ne peuvent donc pas être utilisées comme exemples contextuels indépendants pour annoncer une probabilité Ultra.

## Interprétation et limites

1. **Pas de référence fiable pour les trois modes.** 2X-10X n’a que deux retours directionnels dans les feedbacks pickle réunis ; Ultra n’en a aucun. Les taux apparents de 100 % sur deux observations ne constituent pas une preuve.
2. **Grosse Côte domine les données.** Les taux historiques sont descriptifs et reflètent un ancien moteur, ses règles de feedback et ses conditions de collecte ; ils ne mesurent pas le candidat V2.
3. **Les taux de seuils sont des fréquences empiriques, pas des probabilités calibrées.** Les Brier indiqués sont ceux d’une référence walk-forward simple, calculée avec le taux des observations précédentes (après cinq observations). Ils ne sont pas le Brier du moteur V2.
4. **Aucune comparaison V2 contre baseline n’est possible pour l’instant.** Les prédictions V2 doivent stocker leurs probabilités au moment où elles sont émises, puis être évaluées uniquement après observation du maximum réel.
5. **Pas d’agrégation inter-sources.** Les fichiers pickle et la base SQLite sont deux périodes/systèmes historiques distincts. Ils restent séparés jusqu’à une déduplication traçable.
6. **Les résultats ≥10x restent dans une mémoire haute distincte** pour les analyses 10x/25x/30x/100x ; ils ne sont pas mélangés à la distribution ordinaire.

## Décision de référence

La référence actuelle est **descriptive et provisoire**. Le candidat V2 ne doit pas annoncer de probabilité calibrée ni revendiquer une amélioration prédictive sur cette base. La comparaison V2 / baseline sera activée quand un volume suffisant de prédictions V2 horodatées, avec seuils et probabilités stockés avant le résultat, aura été résolu.
