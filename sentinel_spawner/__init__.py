"""
Extension of JupyterHub's KubeSpawner with enhanced error handling

This package provides:
- SentinelSpawner: Extends KubeSpawner with advanced error handling, AI feedback, and Prometheus integration.
"""

from .spawner import SentinelSpawner

__all__ = ["SentinelSpawner"]
