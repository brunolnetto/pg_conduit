# ==============================================================================
# pg_conduit — extensão (PGXS, só SQL)
# ==============================================================================
#   make && sudo make install          # arquivos em $(pg_config --sharedir)/extension
#   psql -c 'CREATE EXTENSION pg_conduit CASCADE'
#
# sql/pg_conduit--<versão>.sql é gerado do motor (pg_conduit.sql + engine/) por
# scripts/build_extension.sh. O script é idempotente, então o upgrade de uma versão
# anterior é o próprio script novo: para cada versão em UPGRADE_FROM, gera
# sql/pg_conduit--<anterior>--<versão>.sql (ALTER EXTENSION pg_conduit UPDATE).
# ==============================================================================
EXTENSION    = pg_conduit
EXTVERSION   = $(shell sed -n "s/^default_version = '\(.*\)'/\1/p" $(EXTENSION).control)
UPGRADE_FROM = 0.1.0

EXT_SCRIPT   = sql/$(EXTENSION)--$(EXTVERSION).sql
UPGRADES     = $(foreach v,$(UPGRADE_FROM),sql/$(EXTENSION)--$(v)--$(EXTVERSION).sql)
DATA_built   = $(EXT_SCRIPT) $(UPGRADES)

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

$(EXT_SCRIPT): $(EXTENSION).sql $(wildcard engine/*.sql) scripts/build_extension.sh scripts/expand_sql.sh
	@mkdir -p sql
	bash scripts/build_extension.sh > $@.tmp && mv $@.tmp $@

sql/$(EXTENSION)--%--$(EXTVERSION).sql: $(EXT_SCRIPT)
	cp $< $@
