# Superset 4.1.2 avec le pilote PostgreSQL (absent de l'image officielle) et l'initialisation de VigieInterne.
FROM apache/superset:4.1.2@sha256:15e110b8533d3cb6a0d529512ea71252b0ac62e3f72b1f7a5000f1361822ac26

USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
COPY --chown=superset:superset superset_config.py /app/pythonpath/superset_config.py
COPY --chown=superset:superset demarrer.sh initialiser.py paquet.py comptes.py graphiques.yml /app/vigie/
USER superset

CMD ["bash", "/app/vigie/demarrer.sh"]
