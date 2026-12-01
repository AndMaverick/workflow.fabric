# workflow.fabric server and worker image. The runtime has no third-party dependencies.
FROM python:3.13-slim AS build
WORKDIR /src
COPY pyproject.toml LICENSE NOTICE.md ./
COPY src ./src
RUN pip install --no-cache-dir --prefix=/install .

FROM python:3.13-slim
RUN useradd --system --uid 10001 --home-dir /data --shell /usr/sbin/nologin fabric \
    && mkdir -p /data /backups && chown fabric:fabric /data /backups
COPY --from=build /install /usr/local
COPY LICENSE NOTICE.md /usr/share/doc/workflow-fabric/
USER fabric
WORKDIR /data
VOLUME ["/data", "/backups"]
EXPOSE 8080
ENV PYTHONUNBUFFERED=1
# Set FABRIC_ADMIN_TOKEN at run time (fabric token-generate prints one). The token is stored hashed.
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import sys,urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/readyz', timeout=2).status == 200 else 1)"]
ENTRYPOINT ["fabric"]
CMD ["serve", "--db", "/data/fabric.db", "--host", "0.0.0.0", "--port", "8080", "--backup-dir", "/backups"]
