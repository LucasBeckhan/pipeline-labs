SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

COMPOSE := docker compose --env-file versions.env --file compose.yaml
# Bind-mounted outputs should belong to the person running Make on Linux/macOS.
# Direct Compose users can export the same variables before starting services.
export LAB_UID ?= $(shell id -u)
export LAB_GID ?= $(shell id -g)

EVENTS ?= 2000
SEED ?= 7
DUPLICATE_RATE ?= 0.03
INVALID_RATE ?= 0.02
LATE_RATE ?= 0.03
FILE_PARTITIONS ?= 8

TOPIC ?= pipeline-events
KAFKA_PARTITIONS ?= 4
KAFKA_REPLICATION_FACTOR ?= 1
KAFKA_RATE ?= 0
MAX_MESSAGES ?= 10
# Empty means preserve the existing worker count, or start one on a new cluster.
# Explicit WORKERS=N applies to both startup and every job target. `*-scale`
# defaults to two when WORKERS is omitted.
WORKERS ?=
WORKER_INDEX ?= 1

SPARK_MASTER ?= spark://spark-master:7077
SPARK_INPUT ?= /workspace/data/generated
SPARK_BATCH_OUTPUT ?= /workspace/output/spark/batch
SPARK_STREAM_INPUT ?= /workspace/data/stream/inbox
SPARK_STREAM_OUTPUT ?= /workspace/output/spark/streaming
SPARK_STREAM_CHECKPOINT ?= /workspace/checkpoints/spark/streaming
SPARK_KAFKA_OUTPUT ?= /workspace/output/spark/kafka-streaming
SPARK_KAFKA_CHECKPOINT ?= /workspace/checkpoints/spark/kafka-streaming
SPARK_KAFKA_PACKAGE ?= org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0
SPARK_SHUFFLE_PARTITIONS ?= 8
SPARK_SUBMIT := spark-submit \
	--master $(SPARK_MASTER) \
	--conf spark.driver.host=spark-client \
	--conf spark.driver.bindAddress=0.0.0.0

FLINK_MAIN_CLASS ?= com.example.pipeline.FlinkPipelineJob
FLINK_JAR ?= /workspace/labs/flink/target/flink-pipeline-lab-1.0.0.jar
FLINK_INPUT ?= /workspace/data/generated
FLINK_OUTPUT ?= /workspace/output/flink/bounded
FLINK_CHECKPOINT ?= /workspace/checkpoints/flink/bounded
FLINK_STREAM_OUTPUT ?= /workspace/output/flink/streaming
FLINK_STREAM_CHECKPOINT ?= /workspace/checkpoints/flink/streaming
FLINK_KAFKA_ONCE_OUTPUT ?= /workspace/output/flink/kafka-once
FLINK_KAFKA_ONCE_CHECKPOINT ?= /workspace/checkpoints/flink/kafka-once
FLINK_PARALLELISM ?= 2
FLINK_GROUP_ID ?= flink-pipeline-lab

RAY_RUN_ID ?= ray-data-demo
RAY_OUTPUT_ROOT ?= /workspace/output/ray
RAY_KAFKA_OUTPUT ?= /workspace/output/ray/kafka-once
RAY_SCORER_ACTORS ?= 2
RAY_BATCH_SIZE ?= 512

REFERENCE ?= /workspace/output/reference/manifest.json
CAPSTONE_ID := $(shell date -u +%Y%m%dT%H%M%SZ)

.PHONY: help versions doctor prepare status down \
	build build-common build-spark build-flink build-ray pull-kafka \
	generate generate-exact reference test test-all test-common \
	kafka-start kafka-up kafka-down kafka-topic-create kafka-topic-delete \
	kafka-topic-describe kafka-topic-list kafka-produce kafka-consume \
	spark-up spark-down spark-scale spark-worker-ui spark-batch spark-stream spark-stream-stage spark-kafka \
	spark-skew spark-join spark-declarative spark-declarative-dry-run spark-batch-test spark-inspect spark-test spark-shell \
	spark-operator-check spark-operator-answer spark-operator-run spark-operator-solution-run \
	flink-up flink-down flink-scale flink-build flink-run flink-kafka flink-kafka-once \
	flink-sql flink-test flink-operator-check flink-operator-answer flink-operator-run flink-operator-solution-run \
	ray-up ray-down ray-scale ray-core ray-data ray-kafka-once ray-test ray-dashboard \
	verify-spark verify-flink verify-ray capstone logs-kafka logs-spark logs-flink logs-ray \
	production-demo production-test k8s-doctor

help: ## Show the runnable lab commands.
	@awk 'BEGIN {FS = ":.*## "; printf "Usage: make <target> [NAME=value]\n\n"} /^[a-zA-Z0-9_.-]+:.*## / {printf "  %-28s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

versions: ## Print the pinned runtime and image versions.
	@sed -n '/^[A-Z][A-Z_]*=/p' versions.env

doctor: ## Check Docker, Compose, resources, ports, and the Compose model.
	@bash scripts/doctor.sh

k8s-doctor: ## Read-only check of kubectl, context, nodes, and optional engine CRDs.
	@bash scripts/k8s-doctor.sh

prepare: ## Create bind-mounted data, state, output, and dependency-cache paths.
	@mkdir -p \
		data/generated \
		data/stream/inbox \
		output \
		checkpoints \
		.cache/java-user \
		.cache/ivy2/cache \
		.cache/m2 \
		.cache/spark-local \
		.cache/spark-worker

status: ## Show all lab containers, including stopped containers.
	@$(COMPOSE) ps --all

down: ## Stop every lab service while preserving Kafka data and generated files.
	@$(COMPOSE) down --remove-orphans

build: build-common build-spark build-flink build-ray ## Build every lab image.

build-common: prepare ## Build the small Python/Kafka/verifier toolbox image.
	@$(COMPOSE) --profile common build common

build-spark: prepare ## Build Spark 4.2.0 with Python 3.11 and Java 17.
	@$(COMPOSE) --profile spark build spark-client

build-flink: prepare ## Build Flink 2.2.1 with Java 17 and Maven.
	@$(COMPOSE) --profile flink build flink-client

build-ray: prepare ## Build the separate Ray 2.58.0 Python image.
	@$(COMPOSE) --profile ray build ray-client

pull-kafka: ## Pull the pinned Apache Kafka image.
	@$(COMPOSE) --profile kafka pull kafka

generate: build-common ## Generate deterministic JSONL events (override EVENTS, SEED, rates).
	@$(COMPOSE) --profile common run --rm --no-deps common \
		python tools/generate_events.py \
		--events $(EVENTS) \
		--seed $(SEED) \
		--duplicate-rate $(DUPLICATE_RATE) \
		--invalid-rate $(INVALID_RATE) \
		--late-rate $(LATE_RATE) \
		--partitions $(FILE_PARTITIONS) \
		--output /workspace/data/generated

generate-exact: ## Generate the cross-engine verification dataset (late events disabled).
	@$(MAKE) generate LATE_RATE=0

reference: build-common ## Compute the dependency-free expected-result manifest.
	@$(COMPOSE) --profile common run --rm --no-deps common \
		python tools/reference_pipeline.py \
		--input /workspace/data/generated \
		--output $(REFERENCE)

test: test-common ## Run fast engine-neutral tests.

test-all: test-common spark-test flink-test ray-test ## Run all unit/integration tests in their images.

production-demo: ## Run the retry/CDC lab on host Python 3 (no Docker or packages).
	@python3 -m labs.production.correctness_lab

production-test: ## Verify durable retry, corrections and tombstones without Docker.
	@python3 -m unittest discover -s tests -p 'test_production_correctness.py' -v

test-common: build-common ## Run engine-neutral contract, verifier and correctness tests.
	@$(COMPOSE) --profile common run --rm --no-deps common \
		pytest -q tests/test_event_model.py tests/test_verifier.py tests/test_repository.py tests/test_production_correctness.py

kafka-start: prepare ## Start the single-node Kafka 4.2.1 KRaft broker.
	@$(COMPOSE) --profile kafka up --detach --wait kafka

kafka-up: kafka-start ## Start Kafka and idempotently create the default topic.
	@bash scripts/kafka-topic.sh create $(TOPIC) $(KAFKA_PARTITIONS) $(KAFKA_REPLICATION_FACTOR)

kafka-down: ## Stop Kafka without deleting its named volume.
	@$(COMPOSE) --profile kafka stop kafka

kafka-topic-create: kafka-start ## Create TOPIC with the requested partitions.
	@bash scripts/kafka-topic.sh create $(TOPIC) $(KAFKA_PARTITIONS) $(KAFKA_REPLICATION_FACTOR)

kafka-topic-delete: kafka-start ## Delete TOPIC if it exists.
	@bash scripts/kafka-topic.sh delete $(TOPIC)

kafka-topic-describe: kafka-start ## Describe TOPIC partitions and leaders.
	@bash scripts/kafka-topic.sh describe $(TOPIC)

kafka-topic-list: kafka-start ## List topics on the lab broker.
	@bash scripts/kafka-topic.sh list

kafka-produce: kafka-topic-create build-common ## Generate events and publish them to Kafka.
	@$(COMPOSE) --profile common --profile kafka run --rm --no-deps common \
		python tools/generate_events.py \
		--events $(EVENTS) \
		--seed $(SEED) \
		--duplicate-rate $(DUPLICATE_RATE) \
		--invalid-rate $(INVALID_RATE) \
		--late-rate $(LATE_RATE) \
		--kafka-brokers kafka:9092 \
		--topic $(TOPIC) \
		--rate $(KAFKA_RATE)

kafka-consume: kafka-topic-create ## Print the first MAX_MESSAGES records from TOPIC.
	@$(COMPOSE) --profile kafka exec -T kafka \
		/opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:9092 \
		--topic $(TOPIC) \
		--from-beginning \
		--max-messages $(MAX_MESSAGES)

spark-up: build-spark ## Start Spark; preserve worker count or use explicit WORKERS=N.
	@bash scripts/cluster-up.sh spark "$(WORKERS)"

spark-down: ## Stop and remove only the Spark cluster containers.
	@$(COMPOSE) --profile spark rm --stop --force spark-client spark-worker spark-master

spark-scale: ## Scale Spark to WORKERS worker containers (default: 2).
	@$(MAKE) spark-up WORKERS=$(if $(strip $(WORKERS)),$(WORKERS),2)

spark-worker-ui: ## Print the dynamic host address of WORKER_INDEX's Spark UI.
	@$(COMPOSE) --profile spark port --index $(WORKER_INDEX) spark-worker 8081

spark-batch: spark-up ## Run the Spark bronze/silver/gold batch pipeline.
	@$(COMPOSE) --profile spark exec -T spark-client \
		$(SPARK_SUBMIT) \
		labs/spark/batch_pipeline.py \
		--input $(SPARK_INPUT) \
		--output $(SPARK_BATCH_OUTPUT) \
		--shuffle-partitions $(SPARK_SHUFFLE_PARTITIONS)

spark-inspect: spark-up ## Inspect Lab 02 outputs, samples, and business invariants.
	@$(COMPOSE) --profile spark exec -T spark-client \
		$(SPARK_SUBMIT) \
		labs/spark/inspect_batch.py \
		--output $(SPARK_BATCH_OUTPUT) \
		--reference $(REFERENCE)

spark-stream-stage: prepare ## Copy generated partitions into the file-stream inbox.
	@find data/generated -maxdepth 1 -type f -name '*.jsonl' -exec cp {} data/stream/inbox/ \;

spark-stream: spark-up ## Run the bounded available-now Structured Streaming file lab.
	@$(COMPOSE) --profile spark exec -T spark-client \
		$(SPARK_SUBMIT) \
		labs/spark/streaming_pipeline.py \
		--input $(SPARK_STREAM_INPUT) \
		--output $(SPARK_STREAM_OUTPUT) \
		--checkpoint $(SPARK_STREAM_CHECKPOINT)

spark-kafka: kafka-topic-create spark-up ## Run Spark Structured Streaming against Kafka.
	@$(COMPOSE) --profile spark --profile kafka exec -T spark-client \
		$(SPARK_SUBMIT) \
		--conf spark.jars.ivy=/workspace/.cache/ivy2 \
		--packages $(SPARK_KAFKA_PACKAGE) \
		labs/spark/kafka_streaming_pipeline.py \
		--brokers kafka:9092 \
		--topic $(TOPIC) \
		--output $(SPARK_KAFKA_OUTPUT) \
		--checkpoint $(SPARK_KAFKA_CHECKPOINT)

spark-skew: spark-up ## Run the skew-observation and salting exercise.
	@$(COMPOSE) --profile spark exec -T spark-client \
		$(SPARK_SUBMIT) labs/spark/skew_lab.py

spark-join: spark-up ## Reproduce join fan-out and compare correct merge/broadcast joins.
	@$(COMPOSE) --profile spark exec -T spark-client \
		$(SPARK_SUBMIT) labs/spark/join_lab.py

spark-declarative: build-spark ## Run the Spark Declarative Pipelines project locally.
	@$(COMPOSE) --profile spark run --rm --no-deps spark-client \
		spark-pipelines run \
		--spec /workspace/labs/spark/declarative/spark-pipeline.yml

spark-declarative-dry-run: build-spark ## Analyze the declarative graph without reading or writing data.
	@$(COMPOSE) --profile spark run --rm --no-deps spark-client \
		spark-pipelines dry-run \
		--spec /workspace/labs/spark/declarative/spark-pipeline.yml

spark-test: build-spark ## Run the Spark transformation tests in local mode.
	@$(COMPOSE) --profile spark run --rm --no-deps spark-client \
		pytest -q tests/test_spark_pipeline.py tests/test_spark_join.py

spark-batch-test: build-spark ## Run only the Lab 02 Spark transformation test.
	@$(COMPOSE) --profile spark run --rm --no-deps spark-client \
		pytest -q tests/test_spark_pipeline.py

spark-operator-check: build-spark ## Check your six Lab 15 Spark TODO implementations.
	@$(COMPOSE) --profile spark run --rm --no-deps spark-client \
		env OPERATOR_IMPL=labs.spark.exercises.operator_exercises \
		pytest -q labs/spark/checks/operator_exercise_checks.py

spark-operator-answer: build-spark ## Check the separate Spark reference solutions.
	@$(COMPOSE) --profile spark run --rm --no-deps spark-client \
		env OPERATOR_IMPL=labs.spark.solutions.operator_solutions \
		pytest -q labs/spark/checks/operator_exercise_checks.py

spark-operator-run: spark-up ## Run your completed Spark operators on raw drill data.
	@$(COMPOSE) --profile spark exec -T spark-client \
		$(SPARK_SUBMIT) labs/spark/operator_drill.py \
		--implementation labs.spark.exercises.operator_exercises

spark-operator-solution-run: spark-up ## Run the Spark solutions on raw drill data.
	@$(COMPOSE) --profile spark exec -T spark-client \
		$(SPARK_SUBMIT) labs/spark/operator_drill.py \
		--implementation labs.spark.solutions.operator_solutions

spark-shell: spark-up ## Open an interactive PySpark shell on the standalone cluster.
	@$(COMPOSE) --profile spark exec spark-client \
		pyspark --master $(SPARK_MASTER) --conf spark.driver.host=spark-client

flink-up: build-flink ## Start Flink; preserve TaskManager count or use explicit WORKERS=N.
	@bash scripts/cluster-up.sh flink "$(WORKERS)"

flink-down: ## Stop and remove only the Flink cluster containers.
	@$(COMPOSE) --profile flink rm --stop --force \
		flink-client flink-taskmanager flink-jobmanager

flink-scale: ## Scale Flink to WORKERS TaskManager containers (default: 2).
	@$(MAKE) flink-up WORKERS=$(if $(strip $(WORKERS)),$(WORKERS),2)

flink-build: build-flink ## Compile, test, and shade the Flink lab JAR with Maven.
	@$(COMPOSE) --profile flink run --rm --no-deps flink-client \
		mvn --batch-mode --no-transfer-progress --file labs/flink/pom.xml clean package

flink-run: flink-build flink-up ## Submit the bounded-file Flink pipeline and wait for completion.
	@$(COMPOSE) --profile flink exec -T flink-client \
		flink run \
		--jobmanager flink-jobmanager:8081 \
		--parallelism $(FLINK_PARALLELISM) \
		--class $(FLINK_MAIN_CLASS) \
		$(FLINK_JAR) \
		--source file \
		--input $(FLINK_INPUT) \
		--output $(FLINK_OUTPUT) \
		--checkpoint $(FLINK_CHECKPOINT) \
		--parallelism $(FLINK_PARALLELISM)

flink-kafka: kafka-topic-create flink-build flink-up ## Submit the continuous Kafka Flink pipeline; inspect/cancel it in the UI.
	@$(COMPOSE) --profile flink --profile kafka exec flink-client \
		flink run \
		--jobmanager flink-jobmanager:8081 \
		--parallelism $(FLINK_PARALLELISM) \
		--class $(FLINK_MAIN_CLASS) \
		$(FLINK_JAR) \
		--source kafka \
		--brokers kafka:9092 \
		--topic $(TOPIC) \
		--group-id $(FLINK_GROUP_ID) \
		--output $(FLINK_STREAM_OUTPUT) \
		--checkpoint $(FLINK_STREAM_CHECKPOINT) \
		--parallelism $(FLINK_PARALLELISM)

flink-kafka-once: kafka-topic-create flink-build flink-up ## Consume Kafka only through offsets visible at job startup.
	@$(COMPOSE) --profile flink --profile kafka exec -T flink-client \
		flink run \
		--jobmanager flink-jobmanager:8081 \
		--parallelism $(FLINK_PARALLELISM) \
		--class $(FLINK_MAIN_CLASS) \
		$(FLINK_JAR) \
		--source kafka \
		--brokers kafka:9092 \
		--topic $(TOPIC) \
		--group-id $(FLINK_GROUP_ID)-once \
		--kafka-bounded \
		--output $(FLINK_KAFKA_ONCE_OUTPUT) \
		--checkpoint $(FLINK_KAFKA_ONCE_CHECKPOINT) \
		--parallelism $(FLINK_PARALLELISM)

flink-sql: flink-build flink-up ## Execute the bounded filesystem Flink SQL pipeline.
	@$(COMPOSE) --profile flink exec -T flink-client \
		sql-client.sh \
		--jar $(FLINK_JAR) \
		--file /workspace/labs/flink/sql/pipeline.sql

flink-test: build-flink ## Run Flink unit tests through Maven.
	@$(COMPOSE) --profile flink run --rm --no-deps flink-client \
		mvn --batch-mode --no-transfer-progress --file labs/flink/pom.xml test

flink-operator-check: build-flink ## Check your six Lab 15 Flink TODO implementations.
	@$(COMPOSE) --profile flink run --rm --no-deps flink-client \
		mvn --batch-mode --no-transfer-progress --file labs/flink/pom.xml \
		-Dtest=FlinkOperatorExercisesCheck test

flink-operator-answer: build-flink ## Check the separate Flink reference solutions.
	@$(COMPOSE) --profile flink run --rm --no-deps flink-client \
		mvn --batch-mode --no-transfer-progress --file labs/flink/pom.xml \
		-Doperator.solution=true -Dtest=FlinkOperatorExercisesCheck test

flink-operator-run: flink-build flink-up ## Run your completed Flink operators on raw drill data.
	@$(COMPOSE) --profile flink exec -T flink-client \
		flink run --jobmanager flink-jobmanager:8081 --parallelism 1 \
		--class com.example.pipeline.exercises.FlinkOperatorDrillJob \
		$(FLINK_JAR)

flink-operator-solution-run: flink-build flink-up ## Run the Flink solutions on raw drill data.
	@$(COMPOSE) --profile flink exec -T flink-client \
		flink run --jobmanager flink-jobmanager:8081 --parallelism 1 \
		--class com.example.pipeline.exercises.FlinkOperatorDrillJob \
		$(FLINK_JAR) --solution

ray-up: build-ray ## Start Ray; preserve worker count or use explicit WORKERS=N.
	@bash scripts/cluster-up.sh ray "$(WORKERS)"

ray-down: ## Stop and remove only the Ray cluster containers.
	@$(COMPOSE) --profile ray rm --stop --force ray-client ray-worker ray-head

ray-scale: ## Scale Ray to WORKERS worker containers (default: 2).
	@$(MAKE) ray-up WORKERS=$(if $(strip $(WORKERS)),$(WORKERS),2)

ray-core: ray-up ## Run the Ray Core tasks, actor, object-store, and retry lab.
	@$(COMPOSE) --profile ray exec -T ray-client \
		python labs/ray/core_pipeline.py \
		--input /workspace/data/generated \
		--output /workspace/output/ray/core.json

ray-data: ray-up ## Run Ray Data ETL plus actor-pool scoring.
	@$(COMPOSE) --profile ray exec -T ray-client \
		python labs/ray/data_pipeline.py \
		--input /workspace/data/generated \
		--output-root $(RAY_OUTPUT_ROOT) \
		--run-id $(RAY_RUN_ID) \
		--scorer-actors $(RAY_SCORER_ACTORS) \
		--batch-size $(RAY_BATCH_SIZE)

ray-kafka-once: kafka-topic-create ray-up ## Run Ray Data's bounded Kafka read (not a stream processor).
	@$(COMPOSE) --profile ray --profile kafka exec -T ray-client \
		python labs/ray/kafka_once_pipeline.py \
		--brokers kafka:9092 \
		--topic $(TOPIC) \
		--output $(RAY_KAFKA_OUTPUT)

ray-test: build-ray ## Run Ray tests in an isolated single-container local runtime.
	@$(COMPOSE) --profile ray run --rm --no-deps ray-client \
		env -u RAY_ADDRESS pytest -q tests/test_ray_pipeline.py

ray-dashboard: ray-up ## Print the Ray Dashboard address.
	@printf 'Ray Dashboard: http://localhost:18265\n'

verify-spark: build-common reference ## Compare the Spark batch run with the reference result.
	@$(COMPOSE) --profile common run --rm --no-deps common \
		python tools/verify_outputs.py \
		--engine spark \
		--output $(SPARK_BATCH_OUTPUT) \
		--reference $(REFERENCE)

verify-flink: build-common reference ## Compare the bounded Flink run with the reference result.
	@$(COMPOSE) --profile common run --rm --no-deps common \
		python tools/verify_outputs.py \
		--engine flink \
		--output $(FLINK_OUTPUT) \
		--reference $(REFERENCE)

verify-ray: build-common reference ## Compare the selected Ray run with the reference result.
	@$(COMPOSE) --profile common run --rm --no-deps common \
		python tools/verify_outputs.py \
		--engine ray \
		--output $(RAY_OUTPUT_ROOT)/$(RAY_RUN_ID) \
		--reference $(REFERENCE)

capstone: ## Run and verify all three engines sequentially, stopping each before the next.
	@$(MAKE) generate-exact
	@$(MAKE) reference
	@$(MAKE) spark-batch
	@$(MAKE) verify-spark
	@$(MAKE) spark-down
	@$(MAKE) flink-run FLINK_OUTPUT=/workspace/output/flink/capstone-$(CAPSTONE_ID)
	@$(MAKE) verify-flink FLINK_OUTPUT=/workspace/output/flink/capstone-$(CAPSTONE_ID)
	@$(MAKE) flink-down
	@$(MAKE) ray-data RAY_RUN_ID=capstone-$(CAPSTONE_ID)
	@$(MAKE) verify-ray RAY_RUN_ID=capstone-$(CAPSTONE_ID)
	@$(MAKE) ray-down

logs-kafka: ## Follow Kafka logs.
	@$(COMPOSE) --profile kafka logs --follow kafka

logs-spark: ## Follow Spark master and worker logs.
	@$(COMPOSE) --profile spark logs --follow spark-master spark-worker

logs-flink: ## Follow Flink JobManager and TaskManager logs.
	@$(COMPOSE) --profile flink logs --follow flink-jobmanager flink-taskmanager

logs-ray: ## Follow Ray head and worker logs.
	@$(COMPOSE) --profile ray logs --follow ray-head ray-worker
