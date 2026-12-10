"""Entrée WSGI facultative pour Gunicorn / FadeHost.

Pour une exécution directe, `python main.py` reste disponible.
"""
import os
import logging

import main as engine

app = engine.app

webhook_base = os.getenv("WEBHOOK_URL", "").strip()
if not engine.BOT_TOKEN or engine.BOT_TOKEN == "TON_BOT_TOKEN_ICI":
    raise RuntimeError("Le secret BOT_TOKEN doit être configuré dans l’environnement de déploiement.")
if not webhook_base.startswith("https://"):
    raise RuntimeError("Pour Gunicorn, configure WEBHOOK_URL avec l'URL publique HTTPS de l'application.")

engine.bot.set_webhook(url=webhook_base.rstrip("/") + "/" + engine.BOT_TOKEN)
logging.info("[WSGI] Webhook Telegram configuré; scheduler et tâches persistées initialisés.")
