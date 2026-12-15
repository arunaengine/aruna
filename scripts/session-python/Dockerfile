# Builds the Python session image with conda, ipykernel and the session helper.
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0

FROM condaforge/miniforge3:26.9.4-2

RUN pip install --no-cache-dir \
      ipykernel==7.4.0 \
      jupyter-client==8.10.0 \
      fsspec==2026.9.0 \
      s3fs==2026.9.0

COPY scripts/session-helper/session-helper /opt/aruna/session-helper
COPY scripts/session-helper/session-start /opt/aruna/session-start
RUN chmod 0755 /opt/aruna/session-helper /opt/aruna/session-start \
    && python -m ipykernel install --name python3 --prefix /usr/local

ENV ARUNA_SESSION_KERNEL=python3
ENV JUPYTER_PATH=/usr/local/share/jupyter
WORKDIR /work
USER 65534:65534
ENTRYPOINT []
CMD ["/opt/aruna/session-start"]
