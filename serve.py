"""Gunicorn entry point for the ORB app and its polling thread."""
from threading import Thread

from orb import app, load, loop

load()
Thread(target=loop, daemon=True, name="orb-polling").start()
