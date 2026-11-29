# dashboard/db.py
"""Connexion PostgreSQL partagée par le dashboard et le script de données fictives.

Le mot de passe est lu dans le fichier .env (POSTGRES_PASSWORD) : il n'est jamais écrit dans le code.
Variables optionnelles : POSTGRES_USER, POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB.
"""
import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(ROOT, ".env"))


def make_engine():
    # DASHBOARD_DB_URL permet de surcharger la connexion (utile pour des tests hors Docker)
    url = os.getenv("DASHBOARD_DB_URL")
    if not url:
        password = os.getenv("POSTGRES_PASSWORD")
        if not password:
            raise RuntimeError(
                "POSTGRES_PASSWORD introuvable : crée le fichier .env à la racine du dépôt "
                "(copy .env.example .env)."
            )
        url = URL.create(
            "postgresql+psycopg2",
            username=os.getenv("POSTGRES_USER", "intrusion_user"),
            password=password,
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", "5433")),  # port publié par docker-compose
            database=os.getenv("POSTGRES_DB", "intrusion_db"),
        )
    return create_engine(url, pool_pre_ping=True)
