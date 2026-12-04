# PostgreSQL 15 com pg_cron (agendador do pgflow) e dblink (workers assíncronos).
# A imagem oficial baseada em Debian já traz o repositório apt.postgresql.org (PGDG).
FROM postgres:15-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends "postgresql-${PG_MAJOR}-cron" \
 && rm -rf /var/lib/apt/lists/*

# pg_cron precisa ser carregado no boot e saber em qual banco criar os jobs.
CMD ["postgres", \
     "-c", "shared_preload_libraries=pg_cron", \
     "-c", "cron.database_name=curso_modelagem", \
     "-c", "max_worker_processes=16"]
