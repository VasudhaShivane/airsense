.PHONY: init infra stream replay live serve orchestrate test lint down clean logs
init:            ## create folders the containers write into
	mkdir -p data/lakehouse data/checkpoints secrets && chmod -R 777 data
	cp -n .env.example .env || true
infra:           ## message bus + redis + postgres
	docker compose up -d redpanda redis postgres
stream: init     ## start Spark Bronze/Silver/Gold jobs
	docker compose up -d --build spark
replay:          ## send 3 days of history (with duplicates + bad records) through the pipeline
	docker compose --profile producer run --rm --build producer
live:            ## real-time mode: poll the API every 5 minutes
	docker compose --profile producer-live up -d --build producer-live
serve:           ## 3 API copies + nginx load balancer on http://localhost:8080
	docker compose up -d --build api1 api2 api3 nginx
orchestrate:     ## Airflow UI on http://localhost:8081
	docker compose --profile orchestrate up -d --build airflow
test:
	PYTHONPATH=src python -m pytest -q
lint:
	ruff check src tests airflow
logs:
	docker compose logs -f spark
down:
	docker compose --profile producer --profile producer-live --profile orchestrate down
clean: down        ## also deletes ALL data (fresh start)
	docker compose down -v && rm -rf data/lakehouse data/checkpoints
