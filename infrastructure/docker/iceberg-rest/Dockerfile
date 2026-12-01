FROM tabulario/iceberg-rest:1.6.0

# The default image only embeds the SQLite JDBC driver. A SQLite file cannot
# handle the concurrent commits produced by several Flink jobs (SQLITE_BUSY),
# so the catalog is backed by PostgreSQL. The PostgreSQL JDBC driver is added
# here and loaded explicitly through the classpath below.
ARG POSTGRES_JDBC_VERSION=42.7.4

USER root
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar \
    /usr/lib/iceberg-rest/postgresql.jar
RUN chmod 644 /usr/lib/iceberg-rest/postgresql.jar
USER 1000

WORKDIR /usr/lib/iceberg-rest

# `java -jar` ignores -cp, so the catalog server is started explicitly with
# both the application jar and the PostgreSQL driver on the classpath.
ENTRYPOINT []
CMD ["java", "-cp", "iceberg-rest-image-all.jar:postgresql.jar", "org.apache.iceberg.rest.RESTCatalogServer"]
