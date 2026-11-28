PY ?= python
CFG ?= configs/careerbuilder.yaml

install:        ## core deps
	$(PY) -m pip install -r requirements.txt
data:           ## download CareerBuilder from Kaggle
	bash scripts/download_data.sh
weekend1:       ## data -> features -> validation -> Feast -> two-tower + LightGCN -> LightGBM ranker -> eval
	$(PY) scripts/run_pipeline.py --config $(CFG) --stages data,features,validate,featurestore,retrieval,rank
weekend2:       ## notification models (+ SHAP / fairness / A/B already ran in rank)
	$(PY) scripts/run_pipeline.py --config $(CFG) --stages notify
weekend3:       ## ONNX/Triton export, agent eval, monitoring, registry + promotion gate, report, TF baseline
	$(PY) scripts/run_pipeline.py --config $(CFG) --stages export,agent,monitor,register,report
	$(PY) tf_baseline/two_tower_keras.py --config $(CFG)
all:
	$(PY) scripts/run_pipeline.py --config $(CFG) --stages all
smoke:          ## whole pipeline on small synthetic data, a few minutes
	$(PY) scripts/run_pipeline.py --config configs/synthetic_small.yaml --stages all
olx:            ## REAL data from Kaggle: OLX Jobs Interactions (300K-user sample; needs kaggle CLI + token)
	$(PY) scripts/run_pipeline.py --config configs/olx.yaml --stages all
olx-full:       ## all 65.5M OLX events (high-RAM machine / Colab A100)
	$(PY) scripts/run_pipeline.py --config configs/olx_full.yaml --stages all
xing:           ## REAL data: XING RecSys 2016 (5.7M positive pairs; downloads from GitHub, no token)
	$(PY) scripts/run_pipeline.py --config configs/xing.yaml --stages all
tf-baseline:    ## TensorFlow/Keras two-tower on the same data (after the retrieval stage), then refresh RESULTS.md
	$(PY) tf_baseline/two_tower_keras.py --config $(CFG)
	$(PY) scripts/run_pipeline.py --config $(CFG) --stages report
agent-eval:     ## real LLM agent eval: needs ANTHROPIC_API_KEY or OPENAI_API_KEY
	$(PY) scripts/run_pipeline.py --config $(CFG) --stages agent,report
bench10m:       ## 10M+ application scale benchmark (synthetic)
	$(PY) scripts/benchmark_scale.py --config configs/synthetic_10m.yaml
test:
	$(PY) -m pytest -q -p no:warnings tests
sdk-test:       ## evalwright SDKs: Python suite, TypeScript suite + build, cross-language contract
	cd sdk/python && $(PY) -m pytest -q -p no:warnings && $(PY) -m mypy
	cd sdk/typescript && npm ci && npm run typecheck && npm test && npm run build && npm run check:package
	cd sdk/python && $(PY) -m pytest -q -p no:warnings tests/test_contract.py
REPO = artifacts/careerbuilder/v1/model_repository
gpu-bench:      ## GPU inference benchmark (torch / ORT-CUDA / ORT-TensorRT / native TensorRT); skips what's missing
	$(PY) scripts/gpu_benchmark.py --config $(CFG)
tensorrt:       ## NVIDIA GPU only: build the TensorRT engine for the user tower
	bash scripts/build_tensorrt.sh $(REPO)
triton-perf:    ## NVIDIA GPU: serve with Triton, measure with perf_analyzer
	bash scripts/triton_perf.sh $(REPO)
triton-cpu:     ## Triton on CPU (Mac/Linux, Docker): ONNX towers + FIL ranker
	docker run --rm -p 8000:8000 -p 8002:8002 -v $(PWD)/$(REPO):/models nvcr.io/nvidia/tritonserver:$${TRITON_TAG:-24.08}-py3 \
	  tritonserver --model-repository=/models --model-control-mode=explicit --load-model=user_tower --load-model=item_tower --load-model=ranker
serve-triton:   ## API with towers + ranker on Triton (run triton-cpu first)
	TRITON_URL=localhost:8000 PATHRANK_CONFIG=$(CFG) uvicorn pathrank.serve.app:app --port 8080
feast-ui:       ## browse the feature repo
	cd artifacts/careerbuilder/v1/feature_repo && feast ui
stack:          ## Redis + Triton + API + Prometheus
	docker compose -f deploy/docker-compose.yml up
serve:
	PATHRANK_CONFIG=$(CFG) uvicorn pathrank.serve.app:app --port 8080
mlflow-ui:
	mlflow ui --backend-store-uri sqlite:///mlflow.db
# ---- streaming path: Kafka (KRaft) -> Spark Structured Streaming -> S3 (MinIO). streaming/README.md
SCFG ?= configs/olx_streaming.yaml
COMPOSE = docker compose -f deploy/docker-compose.yml --profile streaming
stream-up:      ## Kafka (KRaft, no ZooKeeper) + MinIO (bucket pathrank) in Docker
	$(COMPOSE) up -d kafka minio
stream-down:    ## stop Kafka + MinIO and drop their volumes
	$(COMPOSE) down -v
stream-events:  ## OLX interactions.csv -> data/raw/olx/events.parquet (time-sorted, what the producer replays)
	$(PY) scripts/streaming.py to-parquet --config $(SCFG)
stream-producer-build:  ## Java producer fat jar (Maven, JDK 17+)
	cd streaming/producer && mvn -q -DskipTests package
stream-run:     ## streaming job, continuous mode (runs until Ctrl+C / SIGTERM; a quiet producer does not stop it)
	$(PY) scripts/streaming.py stream --config $(SCFG) --mode continuous
stream-bench:   ## all four numbers: producer throughput, Kafka->S3 lag, Spark vs pandas, parity; fills the README
	PY=$(PY) CFG=$(SCFG) bash scripts/stream_bench.sh
stream-batch-parity:  ## Spark batch vs pandas AsOf features on the full events, with timings
	$(PY) scripts/streaming.py batch-parity --config $(SCFG)
stream-report:
	$(PY) scripts/streaming.py report --config $(SCFG)
stream-smoke:   ## no Docker: synthetic events, Kafka-shaped files -> streaming job -> both parity checks
	$(PY) scripts/streaming.py synth --config configs/streaming_smoke.yaml --n 300000
	$(PY) scripts/streaming.py kafka-files --config configs/streaming_smoke.yaml --out data/streaming_smoke/kafka_files --chunk 50000
	PATHRANK_ALLOW_RESET=1 $(PY) scripts/streaming.py stream --config configs/streaming_smoke.yaml --source files --files-dir data/streaming_smoke/kafka_files --reset --mode benchmark --expect-offsets data/streaming_smoke/kafka_files_expected_offsets.json
	$(PY) scripts/streaming.py stream-parity --config configs/streaming_smoke.yaml --expect-offsets data/streaming_smoke/kafka_files_expected_offsets.json
	$(PY) scripts/streaming.py reconcile --config configs/streaming_smoke.yaml --expect-offsets data/streaming_smoke/kafka_files_expected_offsets.json
	$(PY) scripts/streaming.py batch-parity --config configs/streaming_smoke.yaml
validate-mac:   ## EVERYTHING the docs mark "not measured yet" (hours); phases: tests chaos v1 v2 cluster power ml docs
	bash scripts/mac_validation.sh
evolution-docs: ## regenerate docs/before_after_benchmarks.md + failure_injection_results.md from result files
	$(PY) scripts/build_evolution_docs.py
topology-bench: ## three_queries vs single_read, file source, 5 interleaved reps (needs EVENTS=)
	$(PY) benchmarks/run_topology.py --events $(EVENTS) --reps 5
observability-proof: ## inject storage slowdown + CPU contention, require correct attribution (needs EVENTS=)
	$(PY) benchmarks/run_observability_proof.py --events $(EVENTS)
.PHONY: validate-mac evolution-docs topology-bench observability-proof
chaos:          ## failure-injection suite (Spark local, no Docker): crash points, replays, corruption
	$(PY) -m pytest -q -p no:warnings tests/chaos
chaos-kafka:    ## broker/network/MinIO failure tests against Docker (deploy/docker-compose.cluster.yml)
	bash tests/chaos/compose/run_all.sh
.PHONY: chaos chaos-kafka
.PHONY: stream-up stream-down stream-events stream-producer-build stream-run stream-bench stream-batch-parity stream-report stream-smoke
.PHONY: tf-baseline agent-eval olx olx-full xing sdk-test gpu-bench install data weekend1 weekend2 weekend3 all smoke bench10m test serve mlflow-ui tensorrt triton-perf triton-cpu serve-triton feast-ui stack

# ---- sponsored jobs (ads): Spring Boot auction service + Flink CTR job + click sim. ads/README.md
FLINK_OPENS = --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.sql/java.sql=ALL-UNNAMED
ads-build:      ## ads-core + ad-server + ctr-aggregator jars (Maven, JDK 21: the ad server uses virtual threads)
	cd ads && mvn -B -q -DskipTests package
ads-test:       ## JUnit 5 + Mockito, Flink mini-cluster, Testcontainers (Kafka, Redis, PostgreSQL, CockroachDB) + security tests; needs Docker
	cd ads && mvn -B verify
ads-up:         ## Kafka + Redis in Docker
	$(COMPOSE) up -d --wait kafka redis
ads-campaigns:  ## campaigns on real OLX jobs + simulator inputs -> ads/data/
	$(PY) ads/sim/make_campaigns.py --events data/raw/olx/events.parquet
ads-flink:      ## Flink CTR job (embedded local cluster)
	java $(FLINK_OPENS) -jar ads/ctr-aggregator/target/ctr-aggregator.jar --from latest
ads-server:     ## Spring Boot ad server on :8090 (JWT auth on; log in at POST /auth/token, demo users in application.yml)
	java -jar ads/ad-server/target/ad-server.jar
ads-sim:        ## click simulator against a running ad server + Flink job
	$(PY) ads/sim/click_sim.py --requests 200000
ads-load:       ## k6 load test on POST /ads/auction (Docker)
	docker run --rm -i --add-host=host.docker.internal:host-gateway -v "$(PWD)/ads:/ads" -v "$(PWD)/results/ads:/results" grafana/k6 run /ads/bench/auction.js
ads-report:
	$(PY) ads/sim/report.py
ads-bench:      ## everything above end to end, fills results/RESULTS_ads.md
	PY=$(PY) bash ads/bench/ads_bench.sh
.PHONY: ads-build ads-test ads-up ads-campaigns ads-flink ads-server ads-sim ads-load ads-report ads-bench

# ---- ads v2: shared budgets (JPA on PostgreSQL / CockroachDB), virtual threads, Valkey, JWT auth, console
ads-db-up:      ## PostgreSQL :5432, CockroachDB :26257, Valkey :6380 in Docker
	$(COMPOSE) --profile ads up -d --wait postgres cockroach valkey
ads-server-pg:  ## ad server with budgets in PostgreSQL (run two with --server.port=8091/8092 to share them)
	java -jar ads/ad-server/target/ad-server.jar --spring.profiles.active=postgres --ads.budget-store=jpa
ads-compare:    ## platform vs virtual threads, auth off vs on (k6), then the live authorization probe
	PY=$(PY) bash ads/bench/compare.sh
ads-valkey:     ## the full ads bench with Valkey instead of Redis -> results/RESULTS_ads_valkey.md
	CACHE=valkey PY=$(PY) bash ads/bench/ads_bench.sh
ads-overspend:  ## two ad server processes charging one budget, on PostgreSQL then CockroachDB
	$(PY) ads/bench/overspend.py --db postgres
	$(PY) ads/bench/overspend.py --db cockroach
ads-console-install:
	cd ads/console && npm ci
ads-console-dev: ## console on :5180, API proxied to the ad server on :8090
	cd ads/console && npm start
ads-console-test: ## typecheck + Jest/React Testing Library + production Webpack build
	cd ads/console && npm run typecheck && npm test && npm run build
ads-console-e2e: ## Playwright on Chromium, Firefox, WebKit (desktop) + Pixel 7 and iPhone 14 sizes
	cd ads/console && npx playwright install chromium firefox webkit && npm run e2e
ads-console-lighthouse: ## Lighthouse mobile on the production build (needs Chrome)
	cd ads/console && npm run build && npm run lighthouse
ads-v2-report:  ## results/RESULTS_ads_v2.md from everything above
	$(PY) ads/bench/v2_report.py
ads-v2:         ## all of v2 after ads-bench: db up, overspend, compare, Valkey bench, console tests, report
	$(MAKE) ads-db-up ads-overspend ads-compare ads-valkey ads-console-install ads-console-test ads-console-e2e ads-console-lighthouse ads-v2-report
.PHONY: ads-db-up ads-server-pg ads-compare ads-valkey ads-overspend ads-console-install ads-console-dev ads-console-test ads-console-e2e ads-console-lighthouse ads-v2-report ads-v2
