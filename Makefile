.PHONY: up down reset logs psql bad-actor deploy-agent seed-events run-producer run-consumer_dbm

up:
	docker compose up -d

down:
	docker compose down

reset:
	docker compose down -v
	docker compose up -d

logs:
	docker compose logs -f postgres

psql:
	docker exec -it dsm-demo-postgres psql -U postgres dsm_demo

bad-actor:
	bash scripts/bad_actor.sh

deploy-agent:
	sudo cp datadog/postgres.d/conf.yaml \
		/etc/datadog-agent/conf.d/postgres.d/datadog-postgres-dbm-demo.yaml
	sudo systemctl restart datadog-agent
	@echo "Agent restarted. Verify: sudo datadog-agent status | grep -A 30 postgres"

seed-events:
	docker exec -i dsm-demo-postgres psql -U postgres dsm_demo < sql/seed_events.sql
	@echo "Seeded 500 rows. Run SELECT COUNT(*) FROM events; to verify, then make bad-actor."

run-producer:
	. .venv/bin/activate && DD_DATA_STREAMS_ENABLED=true DD_TRACE_AGENT_URL=http://localhost:8126 DD_SERVICE=kinesis-dsm-producer ddtrace-run python kinesis/producer.py

run-consumer_dbm:
	. .venv/bin/activate && DD_DATA_STREAMS_ENABLED=true DD_TRACE_AGENT_URL=http://localhost:8126 DD_SERVICE=kinesis-dsm-consumer ddtrace-run python kinesis/consumer.py
