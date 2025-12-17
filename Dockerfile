# Extend the same JupyterHub image version you’re currently using
# The sentinel-spawner package is dependent on the JupyterHub and KubeSpawner and all their dependencies.
# FROM quay.io/jupyterhub/k8s-hub:4.2.0
FROM cerit.io/hubs/jupyterhub-dev:23-04-2025

# There are three ways to install your package inside the Docker image.
# Uncomment one of the following methods:

USER root

# 1. Install your package from the local wheel file
# Copy the built wheel into the container
COPY dist/sentinel_spawner-1.0.0-py3-none-any.whl /tmp/

# Install the wheel
RUN pip install --no-cache-dir /tmp/sentinel_spawner-1.0.0-py3-none-any.whl && \
    rm -f /tmp/sentinel_spawner-1.0.0-py3-none-any.whl

# 2. Install your published package from PyPI
# RUN pip install --no-cache-dir sentinel-spawner==1.0.0

# 3. Install your published package from TestPyPI (for testing)
# RUN pip install --no-cache-dir -i https://test.pypi.org/simple/ sentinel-spawner==1.0.0

USER jovyan