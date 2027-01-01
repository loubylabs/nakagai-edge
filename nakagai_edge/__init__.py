"""Nakagai edge: the connector runtime a user runs on their own machine.

This package holds broker credentials and reads from brokers. It never writes to one
(guardrails.py), and it holds no market judgment: that is the platform's. That
division is why it ships without pandas and without any nakagai.* import, which is
what makes a light `uv tool install nakagai-edge` possible.
"""
