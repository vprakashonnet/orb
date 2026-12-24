"""Gunicorn entry point for the ORB app and its polling thread."""
from orb import app, start_background

start_background()
