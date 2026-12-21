# Deux images dans un fichier : vigie-outils (sources et supervision) et vigie-spark (outils, Java et Spark).
# Le code du projet n'est pas copié : il est monté en lecture seule, donc une modification ne reconstruit rien.
FROM python:3.12.16-slim-bookworm@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2 AS outils
ENV TZ=UTC PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/opt/vigie/src PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl procps \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --uid 1000 --create-home --shell /bin/bash vigie \
 && install -d -o vigie -g vigie /opt/vigie /var/lib/vigie /var/lib/vigie/points /var/lib/vigie/lanceur
COPY exigences-outils.txt /tmp/
RUN pip install -r /tmp/exigences-outils.txt
WORKDIR /opt/vigie
USER vigie

FROM outils AS spark
USER root
# Le dossier man1 évite une erreur connue de l'installation de Java sur une image « slim ».
RUN mkdir -p /usr/share/man/man1 \
 && apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f /usr/bin/java)")")" /opt/java
COPY exigences-spark.txt /tmp/
RUN pip install -r /tmp/exigences-spark.txt
# Connecteurs Kafka, Delta et S3, contrôlés par la somme publiée sur Maven Central. Le miroir de Maven Central tenu par
# Google d'abord : Maven Central refuse les téléchargements répétés des machines de GitHub (HTTP 429).
COPY jars.sha1 /tmp/
RUN cd /usr/local/lib/python3.12/site-packages/pyspark/jars \
 && while read -r somme chemin || [ -n "$somme" ]; do \
      fichier=${chemin##*/}; \
      for depot in https://maven-central.storage-download.googleapis.com/maven2 https://repo1.maven.org/maven2; do \
        curl -fsSL --retry 5 --retry-delay 10 -o "$fichier" "$depot/$chemin" && break; \
      done; \
      echo "$somme  $fichier" | sha1sum -c - || exit 1; \
    done < /tmp/jars.sha1
ENV JAVA_HOME=/opt/java SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark SPARK_CONF_DIR=/opt/vigie/conf PYSPARK_PYTHON=/usr/local/bin/python3
COPY conf/ /opt/vigie/conf/
USER vigie
