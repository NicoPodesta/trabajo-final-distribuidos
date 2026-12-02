SHELL := /bin/bash

up:
	docker compose -f docker-compose.yaml config --services | grep '^client_' | sed 's#^#../output/#' | xargs mkdir -p
	COMPOSE_HTTP_TIMEOUT=300 docker compose -f docker-compose.yaml up --build --remove-orphans --detach
	docker compose -f docker-compose.yaml logs --follow
.PHONY: up

down:
	docker compose -f docker-compose.yaml stop -t 5
	docker compose -f docker-compose.yaml down -v
.PHONY: down

logs:
	@if [ -n "$(NODO)" ]; then \
		services=$$(docker compose -f docker-compose.yaml config --services | grep "^$(NODO)"); \
		if [ -z "$$services" ]; then \
			echo "No se encontraron servicios con prefijo '$(NODO)'" >&2; \
			exit 1; \
		fi; \
		docker compose -f docker-compose.yaml logs --follow $$services; \
	else \
		docker compose -f docker-compose.yaml logs --follow; \
	fi
.PHONY: logs

switch:
	@echo Escenarios de prueba:
	@echo "1) 1 cliente, 1 gateway, 1 tokenizer, 1 q4_word_counter, 1 q5_avg_partial, 1 q5_filter, 1 q1_filter, 1 q2_filter, 1 q2_fetcher"
	@echo "2) 1 cliente, 3 gateways, 3 tokenizers, 3 q4_word_counters, 3 q5_avg_partials, 3 q5_filters, 3 q1_filters, 3 q2_filters, 3 q2_fetchers"
	@echo "3) 2 clientes, 3 gateways, 3 tokenizers, 3 q4_word_counters, 3 q5_avg_partials, 3 q5_filters, 3 q1_filters, 3 q2_filters, 3 q2_fetchers"
	@echo "4) 3 clientes, 3 gateways, 3 tokenizers, 3 q4_word_counters, 3 q5_avg_partials, 3 q5_filters, 3 q1_filters, 3 q2_filters, 3 q2_fetchers, 3 q3_joins, 3 load_balancers, 3 monitores"
	@read -p "Selecciona uno [1-4]: " option; \
	case $$option in \
		1) ../generar-compose.sh docker-compose.yaml 1 1 1 1 1 1 1 1 1 ;; \
		2) ../generar-compose.sh docker-compose.yaml 1 3 3 3 3 3 3 3 3 ;; \
		3) ../generar-compose.sh docker-compose.yaml 2 3 3 3 3 3 3 3 3 ;; \
		4) ../generar-compose.sh docker-compose.yaml 3 3 3 3 3 3 3 3 3 3 3 3 ;; \
		*) echo "Opcion invalida"; exit 1 ;; \
	esac
.PHONY: switch
