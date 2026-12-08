# Miguel IA Lucky Jet V2 — correctifs audit quantitatif

Cette livraison conserve l'interface Mini App existante et son identité visuelle. Elle corrige les calculs, la traçabilité des feedbacks et la récupération asynchrone des tours GameData365.

## Fichiers

- `main.py` : bot Telegram, API Flask, collecte GameData365, mémoire SQLite, file de tâches persistante, feedbacks, accès propriétaire.
- `engines_v2.py` : trois moteurs spécialisés (2X-10X, Grosse Côte, Ultra).
- `static/index.html` : Mini App existante, conservée et ajustée sans refonte visuelle.
- `wsgi.py` : entrée facultative Gunicorn avec webhook HTTPS.
- `tests/` : tests des bornes, du filtrage, des feedbacks, de l'abstention et des contrats de l'interface.
- `BASELINE_PERFORMANCE_REPORT.md` : mesure descriptive des données historiques disponibles, séparée par source et moteur.

## Secrets Replit requis

- `BOT_TOKEN` : token du bot Telegram.
- `GAMEDATA365_API_KEY` : clé API GameData365.
- `WEBAPP_URL` : URL HTTPS publique de la Mini App.
- `OWNER_TELEGRAM_ID` : identifiant Telegram numérique du propriétaire.
- `WEBHOOK_URL` : URL HTTPS publique de base du serveur (requise si lancement avec `wsgi:app`).

Facultatifs : `GAMEDATA365_GAME_ID` (défaut `lucky_jet`), `GAMEDATA365_HISTORY_URL`, `LUCKY_JET_DB_PATH`, `LEGACY_EXPORT_PATH`.

## Démarrage

- Exécution directe : `python main.py`.
- Gunicorn : `gunicorn --workers 1 --bind 0.0.0.0:${PORT:-5000} wsgi:app`.

Utiliser **un seul worker** : le bot, le scheduler et les tâches asynchrones sont conçus pour une instance applicative unique.

## Validation individuelle des modèles

- À chaque analyse alimentée par GameData365, le moteur enregistre une prévision séparée Markov, Bayes, tendance et momentum, associée au dernier `round_id` connu. Les événements évalués doivent être apparus après la création du snapshot et après le round d'ancrage.
- Markov utilise les transitions historiques du même état de trois tours; Bayes utilise la fréquence historique a priori; tendance et momentum utilisent les résultats des contextes historiques les plus proches sur leur variable respective.
- Les quatre modèles prédisent les mêmes événements de seuil par mode. Les snapshots et résultats sont persistés dans `model_forecast_snapshots`; le tableau de bord expose Brier, log-loss, calibration ECE, baseline walk-forward et effectifs par modèle/seuil.
- Une prévision n'entre dans les scores que si son modèle disposait d'au moins 20 observations d'entraînement au moment du snapshot. Un modèle n'est marqué « validé » qu'après au moins 30 évaluations et 30 comparaisons walk-forward, avec Brier meilleur que la baseline, log-loss non dégradé et ECE ≤ 0,15. Aucune performance n'est présumée avant l'arrivée de résultats futurs.
- Cette validation concerne les nouveaux snapshots GameData365; les anciens historiques ne sont pas rétro-étiquetés comme prévisions individuelles.

## Conservation des données

- Aucun fichier de base de données, export, pickle ou secret personnel n'est inclus dans cette archive.
- Par défaut, `bot_data.db` reste à la racine du projet. Le chemin est ancré au dossier du projet, même si le répertoire courant change. Si la base existante se trouve ailleurs, définir `LUCKY_JET_DB_PATH` vers son chemin exact avant le démarrage.
- Ne pas supprimer ni remplacer `bot_data.db`, `ai_state.json`, `advanced_ai.pkl`, `user_history.pkl`, `pattern_memory.pkl`, `feedback*.pkl`, `pending_predictions.pkl` ou les autres fichiers de mémoire existants.
- Si `bot_data.json` existe à la racine (ou si `LEGACY_EXPORT_PATH` le désigne), son export est archivé une seule fois dans SQLite (`legacy_imports`, empreinte SHA-256).
- Les fichiers hérités connus (`feedback*.pkl`, `experience_memory*.pkl`, `history*.pkl`, `pending*.pkl`, mémoires de timing, motifs, hautes cotes, `ai_state.json`, `bot_data.json`, etc.) sont archivés octet pour octet dans `legacy_memory_files`, avec SHA-256 et statut de lecture. Les originaux ne sont ni supprimés ni réécrits. Les structures non reconnues sont conservées en brut. Les sauvegardes `bot_data_*.db`, `.sqlite` et `.dump` présentes dans le projet sont également archivées en binaire. Pour une sauvegarde SQLite historique, seuls les tours `live_rounds` GameData365 sont fusionnés dans la mémoire V2 avec déduplication par `round_id`; les anciennes prédictions, labels Gain/Perte et motifs ne sont pas injectés dans l'apprentissage V2.
- Dans les fichiers actuellement accessibles pour cet audit, je n'ai pas retrouvé `user_history.pkl`, `pattern_memory.pkl`, `pattern_stats.pkl`, `advanced_ai.pkl`, `pending_predictions.pkl`, `pending.pkl`, `feedback_history.pkl`, `feedback_samples.pkl` ni `ai_state.json`. L'importeur les archive s'ils sont présents dans le dossier Replit, mais leur contenu réel et leur migration ne peuvent pas être certifiés sans ces fichiers.
- Les données de l'ancien moteur restent isolées du nouvel apprentissage directionnel V2. Elles servent à la référence historique et à la traçabilité; elles ne sont pas automatiquement transformées en feedbacks V2, car les anciens objectifs Gain/Perte ne sont pas équivalents à l'atteinte de la cible.
- Les anciennes valeurs `2X-5X` restent identifiées comme telles; elles ne sont pas réétiquetées `2X-10X`.
- L'historique de prédictions reste cumulatif. Les anciennes entrées restent consultables; seules les prédictions V2 complètes et traçables servent à la calibration et à l'évaluation du moteur.

## Corrections fonctionnelles

1. Plages : 2X-10X = 2–10x, Grosse Côte = 2–30x, Ultra = 5–100x.
2. Les cotes **>=10x** sont conservées dans l'historique et les métadonnées, mais exclues des statistiques ordinaires, des fenêtres de volatilité et des calculs des moteurs standards.
3. La fenêtre adaptative examine jusqu'à 20 tours récents. Si moins de cinq valeurs ordinaires sont disponibles, le moteur peut enregistrer une observation expérimentale, mais la Mini App et le bot affichent « Signal non confirmé » et ne publient aucune cible recommandée.
4. Les cibles expérimentales utilisent médiane/IQR plutôt que moyenne/écart-type seuls. Une série de résultats faibles ne déclenche plus de bonus automatique de grosse cible. Les scores Markov/Bayes/tendance/momentum restent diagnostiques et ne pilotent pas la valeur de cible tant qu'ils n'ont pas prouvé un gain hors échantillon. L'accord brut entre modules est également diagnostic seulement; le consensus de modèles individuellement vérifiés n'est pas encore activé.
5. Assurance (quantile empirique 20 %), Fiabilité (médiane empirique) et Pertinence (similarité contextuelle) ne sont affichées comme mesurées qu'après au moins 20 retours V2 traçables comparables. Elles ne sont pas des probabilités garanties.
6. Ultra archive les contextes précédant les événements >=10x. Le moteur Ultra n'utilise leur médiane que s'il existe au moins cinq événements similaires avec pertinence suffisante; sinon il reste explicitement non calibré.
7. Les retours Gain/Perte demandent le multiplicateur maximal; l'heure est facultative. Gain/Perte est défini par un seuil opérationnel fixe indépendant : 2x en 2X-10X et Grosse Côte, 5x en Ultra. Les atteintes de l'assurance, de la fiabilité et de la cible sont enregistrées séparément. Les retours -1 min/+1 min sont immédiats et ne demandent ni multiplicateur ni heure.
8. Le seuil Gain/Perte est exactement 2x en 2X-10X/Grosse Côte et 5x en Ultra; il ne dépend plus de l'assurance.
9. Le réajustement des séquences se déclenche tous les 60 résultats de cible V2 traçables par mode. Les motifs et les poids ne sont plus entraînés sur le seul succès du seuil opérationnel. Il ne s'agit pas d'un réentraînement de réseau neuronal.
10. Les prédictions Mini App passent par une file de tâches SQLite persistante : l'interface interroge le statut, et les tâches inachevées sont reprises après redémarrage.
11. L'historique est affiché « Tout » par défaut. Le propriétaire voit les identifiants, expirations exactes WAT et statuts des accès accordés.
12. Les fréquences empiriques des seuils 2x, 5x, 10x et seuils de mode sont estimées à partir de la mémoire durable des tours GameData365. Chaque tour historique est associé uniquement aux tours plus anciens disponibles avant lui; les cotes >=10x restent des résultats pour les seuils hauts mais sont exclues des variables ordinaires de contexte. Un a priori Jeffreys et des intervalles crédibles sont utilisés. Une cible ne devient recommandable qu'avec au moins 50 contextes historiques proches, des intervalles suffisamment resserrés, au moins 30 évaluations walk-forward, un Brier meilleur que la référence, un log-loss non dégradé et une erreur de calibration acceptable.
13. La mémoire de contexte GameData365 est cumulative : elle se construit à partir des tours archivés au fil des analyses, au-delà de la fenêtre courante de 20 tours. Les probabilités de seuil sont communes à la distribution du jeu; les cibles et les validations restent distinctes par mode.
14. La validation expose Brier Score, log-loss, courbes de calibration par classes, intervalles crédibles, risque de surestimation et indicateur de dérive. Une rupture de distribution récente, une qualité de données insuffisante ou des preuves trop faibles entraîne l'abstention.

## Vérifications exécutées sur cette révision

- `python -m py_compile main.py engines_v2.py wsgi.py` : réussi.
- `python -m pytest -q tests` : 45 tests réussis.
- Extraction des scripts intégrés de `static/index.html`, puis `node --check` : réussi.
- Référence historique construite à partir de `feedback.pkl`, `feedback2.pkl`, des mémoires d'expérience, de la base SQLite et des observations de hautes cotes; les sources restent séparées dans `BASELINE_PERFORMANCE_REPORT.md`.
- Test de démarrage du module avec Telegram/Flask simulés et vrais fichiers historiques copiés : 14 fichiers archivés, 1 174 entrées structurées, colonne `target_hit` créée.
- Import de la base SQLite historique fournie : 20 tours GameData365 fusionnés, 15 contextes pré-tour construits; second passage sans doublons. Les anciennes tables de prédictions n'ont pas été fusionnées.
- Test synthétique de mémoire GameData365 : 25 tours archivés, 20 contextes historiques construits sans fuite temporelle, puis estimation empirique produite et correctement laissée non validée. Ce test ne valide pas les appels réseau réels.

**Non vérifié dans cet environnement :** import runtime complet Flask/Telegram (dépendances absentes et installation impossible sans réseau), connexion Telegram réelle, appel GameData365 réel et déploiement Replit. Les tests automatisés ne constituent pas une preuve de performance prédictive sur des résultats futurs.
