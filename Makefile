AWS_ACCESS_KEY_ID ?= $(shell sed -n 's/^AWS_ACCESS_KEY_ID=//p' .env)
AWS_SECRET_ACCESS_KEY ?= $(shell sed -n 's/^AWS_SECRET_ACCESS_KEY=//p' .env)
AWS_ALLOW_HTTP ?= $(shell sed -n 's/^AWS_ALLOW_HTTP=//p' .env)
AWS_REGION ?= $(shell sed -n 's/^AWS_REGION=//p' .env)
DF_TARGET_PARTITIONS ?= $(shell sed -n 's/^DF_TARGET_PARTITIONS=//p' .env)
DF_FILE_SCAN_BYTES_PER_PARTITION ?= $(shell sed -n 's/^DF_FILE_SCAN_BYTES_PER_PARTITION=//p' .env)

AWS_ENDPOINT ?= http://localhost:9000
DF_WORKERS ?= http://localhost:8001,http://localhost:8002,http://localhost:8003,http://localhost:8004
BALLISTA_SCHEDULER ?= df://localhost:50050
BALLISTA_SCHEDULER_HOST ?= localhost

export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_ENDPOINT AWS_ALLOW_HTTP AWS_REGION
export DF_TARGET_PARTITIONS DF_FILE_SCAN_BYTES_PER_PARTITION DF_WORKERS
export BALLISTA_SCHEDULER BALLISTA_SCHEDULER_HOST

CARGO := cargo
COMPOSE := docker compose -f docker-compose.yml -f docker-compose.minio.yml
COMPOSE_SPARK := $(COMPOSE) -f docker-compose.spark.yml
COMPOSE_GRAPHVIZ := $(COMPOSE) -f docker-compose.graphviz.yml
COMPOSE_ALL := docker compose -f docker-compose.yml -f docker-compose.minio.yml -f docker-compose.graphviz.yml -f docker-compose.spark.yml

.DEFAULT_GOAL := help
.PHONY: help minio-up provision provision-datafusion_cluster distributed-up distributed-down ballista-up ballista-down build build-docker down clean reset spark spark-provision spark-build_graph spark-pagerank spark-export slides pdf graphviz-provision graphviz graphviz-down

help: ## эта справка
	@awk -F ':.*## ?|:$$' '/^[a-zA-Z][a-zA-Z0-9_-]*:/ { printf "  %-30s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

minio-up: ## MinIO: S3-стор данных (:9000) и веб-консоль (:9001, minioadmin/minioadmin)
	@$(COMPOSE) up -d --wait minio

provision: minio-up ## [один раз] бакет workshop + миграция AML CSV.gz -> parquet + накат spark-графа из data/spark_graph
	@$(COMPOSE) exec -T -e MC_HOST_local=http://$(AWS_ACCESS_KEY_ID):$(AWS_SECRET_ACCESS_KEY)@localhost:9000 minio sh -c 'mc mb --ignore-existing local/workshop'
	$(CARGO) run --bin precompute_transactions_data
	@test -d data/spark_graph || { echo "нет data/spark_graph — прогоните make spark-provision spark-build_graph spark-pagerank spark-export"; exit 1; }
	@$(COMPOSE) exec -T -e MC_HOST_local=http://$(AWS_ACCESS_KEY_ID):$(AWS_SECRET_ACCESS_KEY)@localhost:9000 minio sh -c 'mc rm --recursive --force local/workshop/spark/graph; mc cp --recursive /data-import/spark_graph/ local/workshop/spark/graph/'

provision-datafusion_cluster: ## [один раз] прогрев linux-бинов кластера в docker-кэше (-j 4)
	$(COMPOSE) run --rm cargo cargo build --release --bin distributed-worker --bin distributed-flight-server --bin ballista-scheduler --bin ballista-executor -j 4

distributed-up: ## 4 воркера datafusion-distributed для примеров 03/04 (minio по depends_on)
	$(COMPOSE) up -d --wait distributed-worker-1 distributed-worker-2 distributed-worker-3 distributed-worker-4

distributed-down: ## остановить 4 воркера datafusion-distributed (minio остаётся)
	$(COMPOSE) rm -sf distributed-worker-1 distributed-worker-2 distributed-worker-3 distributed-worker-4

ballista-up: ## ballista-кластер: планировщик + 4 исполнителя (клиент ballista-cli — на хосте; minio стартует по depends_on)
	$(COMPOSE) up -d --wait ballista-scheduler ballista-executor-1 ballista-executor-2 ballista-executor-3 ballista-executor-4

ballista-down: ## остановить ballista-кластер: планировщик + 4 исполнителя (minio остаётся)
	$(COMPOSE) rm -sf ballista-scheduler ballista-executor-1 ballista-executor-2 ballista-executor-3 ballista-executor-4

build: ## клиентские примеры и CLI: debug на хосте
	$(CARGO) build --examples --bin datafusion-cli --bin datafusion-distributed-cli --bin ballista-cli --bin precompute_transactions_data

build-docker: ## прогреть docker-кэш сборки linux-бинов кластера (-j 4)
	$(COMPOSE) run --rm cargo cargo build --release --bins -j 4

down: ## остановить все контейнеры (minio, distributed, ballista, spark, graphviz)
	$(COMPOSE_ALL) down

clean: ## down + удалить том MinIO с данными
	$(COMPOSE_ALL) down
	@docker volume rm workshop_minio-data 2>/dev/null || true

reset: ## down + снести тома данных (minio, spark) проекта workshop и старого datafusion-workshop
	$(COMPOSE_ALL) down
	@docker rm -f $$(docker ps -aq --filter "label=com.docker.compose.project=datafusion-workshop") 2>/dev/null || true
	@docker volume rm workshop_minio-data workshop_spark-jars workshop_spark-py 2>/dev/null || true
	@docker volume rm datafusion-workshop_minio-data datafusion-workshop_spark-jars datafusion-workshop_spark-py 2>/dev/null || true

## Spark targets
spark: ## spark-цели: spark-provision -> spark-build_graph -> spark-pagerank

spark-provision: ## [один раз] spark: jars (GraphFrames, hadoop-aws) и пакет graphframes-py в тома кластера (падает при неудачном скачивании)
	@$(COMPOSE_SPARK) run --rm spark-provision sh -c '\
		set -e; \
		J=/opt/spark-jars; \
		dl() { test -f "$$2" || { curl -fsSL --retry 5 --retry-delay 2 --retry-all-errors -o "$$2.tmp" "$$1" && mv "$$2.tmp" "$$2"; }; }; \
		dl https://repo1.maven.org/maven2/io/graphframes/graphframes-spark3_2.12/0.12.3/graphframes-spark3_2.12-0.12.3.jar $$J/graphframes-spark3_2.12-0.12.3.jar; \
		dl https://repo1.maven.org/maven2/io/graphframes/graphframes-graphx-spark3_2.12/0.12.3/graphframes-graphx-spark3_2.12-0.12.3.jar $$J/graphframes-graphx-spark3_2.12-0.12.3.jar; \
		dl https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar $$J/hadoop-aws-3.3.4.jar; \
		dl https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar $$J/aws-java-sdk-bundle-1.12.262.jar; \
		test -d /opt/spark-py/graphframes -a -d /opt/spark-py/typing_extensions || \
			pip install --target /opt/spark-py graphframes-py==0.12.3 typing_extensions==4.12.2; \
		ARCH=$$(uname -m); \
		case $$ARCH in \
			aarch64) NUMPY_PLATFORM=manylinux2014_aarch64; NUMPY_ABI=cp38 ;; \
			*) NUMPY_PLATFORM=manylinux2014_x86_64; NUMPY_ABI=cp38 ;; \
		esac; \
		test -d /opt/spark-py/numpy || \
			pip install --target /opt/spark-py --only-binary=:all: \
				--platform $$NUMPY_PLATFORM --python-version 3.8 \
				--implementation cp --abi $$NUMPY_ABI numpy==1.24.4; \
		for f in $$J/*.jar; do \
			test "$$(head -c 2 "$$f")" = PK || { echo "битый jar: $$f"; exit 1; }; \
		done; \
		ls -la $$J /opt/spark-py'

spark-build_graph: ## граф AML на Spark-кластере: вершины и рёбра, запись в spark/graph (кластер поднимает сама: мастер + 2 воркера, UI мастера 8080; minio стартует по depends_on)
	$(COMPOSE_SPARK) up -d --wait spark-master spark-worker-1 spark-worker-2
	$(call spark-submit,build_graph)

spark-pagerank: spark-build_graph ## PageRank GraphFrames поверх spark/graph, запись в spark/graph/pageranks
	$(COMPOSE_SPARK) up -d --wait spark-master spark-worker-1 spark-worker-2
	$(call spark-submit,pagerank)

spark-export: minio-up ## выгрузить spark/graph из MinIO в data/spark_graph (для коммита; накатывает make provision)
	rm -rf data/spark_graph
	@$(COMPOSE) exec -T -e MC_HOST_local=http://$(AWS_ACCESS_KEY_ID):$(AWS_SECRET_ACCESS_KEY)@localhost:9000 minio sh -c 'mc mirror --overwrite local/workshop/spark/graph /data-import/spark_graph'

spark-submit = $(COMPOSE_SPARK) run --rm spark-client /opt/spark/bin/spark-submit \
	--master spark://spark-master:7077 \
	--jars /opt/spark-jars/graphframes-spark3_2.12-0.12.3.jar,/opt/spark-jars/graphframes-graphx-spark3_2.12-0.12.3.jar,/opt/spark-jars/hadoop-aws-3.3.4.jar,/opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar \
	--driver-memory 2g --executor-memory 2500m --executor-cores 2 \
	--conf spark.executor.memoryOverhead=512m \
	--conf spark.sql.shuffle.partitions=16 \
	spark/$(1).py

## Presentterm slides targets
slides: minio-up build ## TUI-презентация presenterm поверх docs/slides.md (Development-режим, Ctrl+R — перечитать)
	@command -v presenterm >/dev/null || { echo "presenterm не найден — поставьте: brew install presenterm"; exit 1; }
	@command -v d2 >/dev/null || echo "d2 не найден — поставьте: brew install d2 (нужен для диаграмм слайдов)"
	presenterm -x --image-protocol iterm2 docs/slides.md $(ARGS)

COLS ?= 94
ROWS ?= 20

pdf: ## экспорт слайдов в workshop.pdf
	@command -v presenterm >/dev/null || { echo "presenterm не найден — поставьте: brew install presenterm"; exit 1; }
	script -q /dev/null /bin/sh -c 'stty rows $(ROWS) cols $(COLS); presenterm --image-protocol iterm2 -e -o workshop.pdf docs/slides.md' $(ARGS)

## Graph Visualiser UI targets
graphviz-provision: ## фронт graphviz: npm install + сборка (пакеты и кэш npm — в томах, повторный запуск быстрый)
	$(COMPOSE_GRAPHVIZ) run --rm graphviz-front sh -c 'npm install --no-audit --no-fund && npm run build'

graphviz: graphviz-provision ballista ## визуализатор графа: API на ballista (порт 8787) + vite-фронт (порт 5173)
	$(COMPOSE_GRAPHVIZ) up -d

graphviz-down: ## остановить визуализатор графа (кластер ballista остаётся)
	$(COMPOSE_GRAPHVIZ) down
