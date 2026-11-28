"""Genera el dataset histórico sucio en landing/ y los pedidos 'futuros' en replay/ (ver datagen.py).
Variables opcionales: N_CUSTOMERS, N_ORDERS, N_FUTURE, DIRT, SEED, TODAY (YYYY-MM-DD para reproducir exacto)."""
import os
from datagen import generate_batch

generate_batch(customers=int(os.getenv("N_CUSTOMERS", 2000)), orders=int(os.getenv("N_ORDERS", 30000)),
               future=int(os.getenv("N_FUTURE", 1500)), dirt=float(os.getenv("DIRT", 1.0)),
               seed=int(os.getenv("SEED", 42)), today=os.getenv("TODAY") or None)
