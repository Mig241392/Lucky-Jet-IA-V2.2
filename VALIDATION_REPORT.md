# Rapport de validation — Miguel IA Lucky Jet V2

Date : 7 décembre 2026

## Révision suivante — validation indépendante Markov / Bayes / tendance / momentum

- Ajout d'une table SQLite `model_forecast_snapshots` avec identifiant, mode, round d'ancrage, date de création, features, probabilités par modèle/seuil et round de résultat futur.
- Les snapshots sont créés uniquement lors des analyses GameData365 avec un `round_id` valide. Les prédictions sans ancre GameData365 ne sont pas utilisées pour cette validation.
- Ajout de `first_seen_at` à `live_rounds` (migration additive) afin de distinguer l'arrivée réelle d'un nouveau round de la date de round et du champ `received_at` actualisé lors des rafraîchissements. Les résultats sont rattachés seulement si le round est postérieur à l'ancre et a été vu après la création du snapshot.
- L'entraînement de chaque snapshot est coupé explicitement à l'index du round d'ancrage; même les lignes ayant un horodatage égal ou postérieur sont exclues après cette ancre.
- Markov, Bayes, tendance et momentum produisent chacun une probabilité de franchir les seuils du mode. Les estimations avec moins de 20 observations d'entraînement restent exclues de l'évaluation.
- La Mini App expose pour chaque modèle et chaque seuil l'effectif, Brier, log-loss, baseline walk-forward, ECE et statut. Le statut validé exige au moins 30 évaluations et 30 comparaisons de référence, un Brier amélioré, un log-loss non dégradé et ECE ≤ 0,15.
- Les anciens rounds ne sont pas transformés rétroactivement en snapshots de prévision individuelle; la validation individuelle commence avec les prévisions enregistrées par cette révision.

## Vérifications logicielles exécutées

- `python -m py_compile main.py engines_v2.py wsgi.py` : réussi.
- `python -m pytest -q tests` : **48 tests réussis**, dont 3 tests ciblés sur les prévisions individuelles, la coupure temporelle, le rattachement des résultats futurs et l’exclusion des quatre modèles du score décisionnel.
- Extraction des scripts intégrés de `static/index.html`, puis `node --check` : réussi.
- L'archive source a été extraite dans un espace de travail séparé; aucun fichier Replit n'a été modifié.
- Test de démarrage du module avec Flask/Telegram simulés et fichiers historiques réels copiés dans un répertoire temporaire : **14 fichiers archivés, 1 174 entrées structurées**, colonne `target_hit` créée. Les originaux ont été conservés.
- Import de la base SQLite historique fournie : 20 tours `live_rounds` GameData365 fusionnés, 15 contextes pré-tour construits; deuxième import sans doublons. Les anciennes prédictions et motifs n'ont pas été fusionnés dans l'apprentissage V2.
- Test synthétique de mémoire GameData365 : 25 tours chronologiques ont produit 20 exemples contextuels; les features de chaque tour n'utilisent que les tours antérieurs à celui-ci. Une estimation empirique a été produite, mais le moteur s'est abstenu de recommander une cible faute de validation walk-forward.

## Contrôles complémentaires de la révision Audit 03

- Correction du raccordement de la probabilité de cible au calcul Brier/log-loss : la validation lit désormais le champ `target_probability` effectivement enregistré avec chaque prédiction, au lieu de chercher la cible dans le dictionnaire des seuils fixes.
- Calcul séparé des taux historiques d’atteinte de l’assurance et de la fiabilité, en plus du seuil opérationnel et de la cible.
- Affichage distinct de ces deux taux dans le tableau de performance de la Mini App.
- Tests de contrat ajoutés pour empêcher la régression de ces trois points.

## Corrections contrôlées par tests

- Seuil opérationnel fixe par mode (2x / 5x), indépendant de l'assurance.
- Enregistrement séparé des atteintes du seuil opérationnel, de l'assurance, de la fiabilité et de la cible.
- Apprentissage des motifs et réentraînement basés sur `target_hit`, et non sur le seul Gain/Perte opérationnel.
- Mémoire durable de contextes GameData365 construite sur l'ensemble des tours archivés; contexte historique calculé à partir des tours plus anciens uniquement.
- Estimations empiriques des seuils avec a priori Jeffreys et intervalles crédibles; une recommandation exige au moins 50 contextes proches, 30 évaluations walk-forward, un Brier meilleur que la référence, un log-loss non dégradé et une erreur de calibration limitée.
- Brier Score, log-loss, calibration par classes, comparaison walk-forward à une référence simple, risque de surestimation et dérive exposés dans les statistiques.
- Abstention : aucune cible recommandée n'est affichée si les preuves sont insuffisantes, la qualité des données faible, un changement de distribution détecté, les événements Ultra comparables insuffisants, ou si les probabilités ne battent pas la référence walk-forward.
- Scores Markov/Bayes/tendance/momentum et accord brut conservés comme diagnostics, mais neutralisés dans le calcul de la cible. Le consensus entre modèles individuellement vérifiés n'est pas encore activé; les scores de chaque module ne disposent pas encore de leur propre validation Brier/log-loss hors échantillon.
- Archive non destructive des fichiers pickle, JSON et sauvegardes SQLite connues, avec SHA-256 et octets bruts conservés dans SQLite.
- Mini App conservée; ajout des probabilités empiriques, intervalles et indicateurs de validation dans la structure existante.

## Référence historique

Voir `BASELINE_PERFORMANCE_REPORT.md`. Les retours pickle sont identifiés comme provenant d'un moteur antérieur; la base SQLite du 3 décembre est une source distincte. Les volumes sont très déséquilibrés : 196 retours directionnels Grosse Côte, 2 en 2X-10X et aucun en Ultra dans les feedbacks pickle réunis. Ces données permettent une description historique, pas une validation prédictive de V2.

## Limites non vérifiées

- L'import et les tests de démarrage ont utilisé des doubles (stubs) Flask/Telegram; l'environnement ne disposait pas des dépendances réelles et l'installation a échoué faute d'accès réseau. Le démarrage avec les vraies bibliothèques n'a donc pas été vérifié.
- Aucun appel réel à GameData365 n'a été effectué; les tests de mémoire GameData365 sont synthétiques.
- Aucun test avec un vrai bot Telegram ou un compte Mini App n'a été effectué.
- Aucun déploiement ni modification Replit n'a été effectué.
- Les fichiers `user_history.pkl`, `pattern_memory.pkl`, `pattern_stats.pkl`, `advanced_ai.pkl`, `pending_predictions.pkl`, `pending.pkl`, `feedback_history.pkl`, `feedback_samples.pkl` et `ai_state.json` n'étaient pas présents parmi les fichiers historiques accessibles. L'importeur est prévu pour les archiver s'ils existent dans le dossier Replit, mais leur contenu réel et leur migration ne sont pas vérifiés ici.
- La validation individuelle Markov/Bayes/tendance/momentum est maintenant instrumentée mais elle ne peut pas encore être considérée comme acquise : il faut attendre au moins 30 évaluations walk-forward comparables par modèle/seuil. Les quatre modules restent à poids décisionnel nul, y compris pour le calcul du timing; leur accord reste purement diagnostique. Aucun consensus pondéré n’est activé.
- Aucun gain prédictif n'est revendiqué. Les probabilités V2 ne pourront être évaluées qu'après collecte de prédictions enregistrées avant les résultats et comparaison chronologique sur données futures.

## Conclusion

Cette révision corrige les contrats d'apprentissage et de feedback, introduit une mémoire de contexte historique GameData365, des estimations empiriques de seuils et une abstention stricte, et documente la référence historique. Elle reste un candidat à valider en environnement Replit, pas une version de production certifiée.
