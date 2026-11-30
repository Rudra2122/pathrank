# PathRank results (olx, feature store v1 / 2069887abe7e)

Users 300,000 | jobs 137,290 | applications 5,412,323 | text encoder: none (16-d)

Time split: start 2020-02-12, ctx 2020-02-20, val 2020-02-22, test 2020-02-23, end 2020-02-25

Applications per split: retriever_train 897,452, ranker_train 436,254, test 925,130

Data validation: 22 checks, 0 errors, 4 warnings (see data_validation.csv).

## Feature store (Feast) and online feature serving

Online store: sqlite; 300,000 users and 126,460 open jobs materialized at 2020-02-23. Offline snapshots: 304,000 user rows, 385,969 job rows.

| parity check (Feast vs feature pipeline) | result |
|---|---|
| pit_parity_tokens_equal | True |
| pit_parity_n_apps_equal | True |
| pit_parity_text_max_abs_diff | 0.0 |
| online_parity_tokens_equal | True |
| online_parity_activity_equal | True |
| online_job_parity_equal | True |
| online_parity_text_max_abs_diff | 0.0 |
| online_parity_num_max_abs_diff | 0.0 |

Online user-feature fetch: p50 0.67 ms, p95 0.75 ms.

## Stage 1: retrieval (test window, each source alone)

| source | recall@100 | ndcg@10 | candidate recall |
|---|---|---|---|
| popularity | 0.0100 | 0.0019 | 0.0100 |
| lp | 0.0056 | 0.0019 | 0.0056 |
| txt | 0.0006 | 0.0001 | 0.0010 |
| tt | 0.0105 | 0.0021 | 0.0245 |
| gcn | 0.0838 | 0.0090 | 0.0838 |
| union_candidates | 0.0361 | 0.0026 | 0.1061 |
Training device: two-tower on cuda:Tesla T4 (114,038 pairs/s), LightGCN on cuda:Tesla T4 (208.3 s).


Avg candidates/user: 544. Test applications to jobs with zero history before the cutoff: 1.2%. LightGCN can score 96.9% of the open catalog and 64.2% of eval users.

(lp = location popularity, txt = text match, tt = two-tower, gcn = LightGCN)

## Stage 2: ranking (test window)

| model | ndcg@10 | map@10 | recall@10 | recall@100 | hit@10 |
|---|---|---|---|---|---|
| popularity | 0.0019 | 0.0008 | 0.0016 | 0.0100 | 0.0135 |
| location_popularity | 0.0019 | 0.0008 | 0.0016 | 0.0056 | 0.0135 |
| two_tower_only | 0.0021 | 0.0009 | 0.0022 | 0.0106 | 0.0134 |
| ranker_v1 | 0.0125 | 0.0056 | 0.0122 | 0.0850 | 0.0720 |
| ranker_v2 | 0.0206 | 0.0096 | 0.0223 | 0.0868 | 0.1044 |

NDCG@10 lift, ranker v2 vs popularity: **971.8%**; vs location popularity: **971.8%**.

Cold users (no history): ndcg@10 0.0005 (n=3175); warm: 0.0300 (n=6825).

### Replayed A/B, ranker v1 (retrieval features) vs v2 (+ context features)

Hash-split arms: diff 0.0075 ndcg@10, 95% CI [0.0049, 0.0100], p=0.000. Paired (same users, both rankers): diff 0.0081, CI [0.0069, 0.0094], relative lift 64.9%.

### SHAP (mean |value|, ranker v2)

| feature | mean abs SHAP |
|---|---|
| title_overlap | 0.7996 |
| gcn_score | 0.4093 |
| job_pop_7d | 0.4058 |
| user_days_since_last | 0.4012 |
| tt_score | 0.4003 |
| txt_rank | 0.2131 |
| job_age_days | 0.1242 |
| user_n_apps | 0.1182 |
| tt_rank | 0.0962 |
| job_pop_all | 0.0641 |

Example "why this job" reasons:

- user 3: *job 35418* -> people with similar applications applied here; getting a lot of applications this week
- user 3: *job 156594* -> people with similar applications applied here; getting a lot of applications this week
- user 3: *job 175535* -> people with similar applications applied here; getting a lot of applications this week
- user 127: *job 24957* -> people with similar applications applied here; getting a lot of applications this week
- user 127: *job 23131* -> people with similar applications applied here; getting a lot of applications this week
- user 127: *job 154337* -> people with similar applications applied here; getting a lot of applications this week

## Stage 3: fairness re-rank (non-metro job exposure)

Non-metro jobs are 0.0% of the open catalog and 0.0% of test applications.

| min non-metro share per prefix | ndcg@10 | non-metro exposure |
|---|---|---|
| 0.0 | 0.0206 | 0.0% |
| 0.1 | 0.0206 | 0.0% |
| 0.2 | 0.0206 | 0.0% |
| 0.3 | 0.0206 | 0.0% |
| 0.4 | 0.0206 | 0.0% |

User-side: ndcg@10 by degree type

| degree | ndcg@10 | users |
|---|---|---|
| None | 0.0206 | 10000 |

## Inference export (ONNX / Triton / TensorRT)

ONNX vs PyTorch max abs diff: user tower 1.19e-07, item tower 5.96e-08, TensorRT source graph 1.19e-07. Top-10 lists identical with ONNX towers: 100.0%. Triton configs validated against the ModelConfig schema: item_tower, ranker, user_tower, user_tower_trt.

| user tower, CPU | batch 1 p50 (ms) | batch 1024 p50 (ms) |
|---|---|---|
| torch | 0.481 | 2.062 |
| onnxruntime | 0.34 | 1.055 |

GPU numbers (Triton + TensorRT) come from scripts/triton_perf.sh on an NVIDIA GPU.

## GPU inference benchmark

Device: **Tesla T4** (14.6 GB, CC 7.5), torch 2.14.1+cu130, CUDA 13.0, ONNX Runtime 1.32.0, TensorRT 11.5.0.63 (fp16 via strongly typed fp16 graph, engine build 3.3 s). Timings are host-to-host (copies included).

**user_tower**

| backend | b1 p50 ms | b1 p99 ms | rows/s @ b4096 | max abs diff | min cosine | vs torch CPU (b1) |
|---|---|---|---|---|---|---|
| torch_cuda | 0.7096 | 0.7723 | 1,562,921 | 1.8e-07 | 1.00000 | -x |
| torch_cuda_fp16 | 0.9716 | 1.0887 | 1,673,280 | 3.1e-04 | 1.00000 | -x |
| ort_cpu | 0.0985 | 0.1464 | - | 1.8e-07 | 1.00000 | -x |
| ort_cuda | 0.3211 | 0.3616 | 1,623,756 | 1.8e-07 | 1.00000 | -x |
| tensorrt | 0.3798 | 0.4216 | 2,974,131 | 9.9e-04 | 1.00000 | -x |

**item_tower**

| backend | b1 p50 ms | b1 p99 ms | rows/s @ b4096 | max abs diff | min cosine | vs torch CPU (b1) |
|---|---|---|---|---|---|---|
| torch_cuda | 0.6433 | 0.9413 | 3,043,715 | 1.5e-07 | 1.00000 | -x |
| torch_cuda_fp16 | 0.8507 | 1.0244 | 3,135,478 | 1.6e-04 | 1.00000 | -x |
| ort_cpu | 0.0703 | 0.1422 | - | 6.0e-08 | 1.00000 | -x |
| ort_cuda | 0.2951 | 0.4159 | 3,023,274 | 1.2e-07 | 1.00000 | -x |

Skipped: user_tower.ort_tensorrt (RuntimeError: TensorrtExecutionProvider not active (got ['CUDAExecutionProvider', 'CPUExecutionProvider'])); user_tower.torch_cpu (RuntimeError: Expected all tensors to be on the same device, but got index is on cpu, different from other tensors on cuda:0 (when checking argument in method wrapper_CUDA__index_select)); item_tower.ort_tensorrt (RuntimeError: TensorrtExecutionProvider not active (got ['CUDAExecutionProvider', 'CPUExecutionProvider'])); item_tower.torch_cpu (RuntimeError: Expected all tensors to be on the same device, but got index is on cpu, different from other tensors on cuda:0 (when checking argument in method wrapper_CUDA__index_select))


## Notifications

Apply-within-2-days classifier: ROC-AUC 0.8643 (recency-only baseline 0.8146), PR-AUC 0.7703 (base rate 0.3168).

Days-to-return regression (returners within cap): MAE 0.6449 days, RMSE 0.9133; median baseline MAE 0.7081.

Targeting: reaching 80% of users who apply within 2 days takes notifying 40.1% of users (59.9% fewer sends than notifying everyone). This is targeting, not causal uplift; the data has no randomized sends.

## Notification agent (LangGraph)

Backend: template. 50 users: ready 100.0%, blocked 0.0%, mean attempts 1.0000, judge quality 0.8750 (0-1). Frequency cap enforced: True. Adversarial guardrail checks caught: 3/3.

Run through the evalwright SDK (experiment `20261129-153456398-5c5e`, 926 spans traced, case latency p50 497 ms):

| score | mean | 95% CI | n | vs previous run |
|---|---|---|---|---|
| delivered | 1.0000 | [1.000, 1.000] | 50 | - |
| first_try | 1.0000 | [1.000, 1.000] | 50 | - |
| judge_quality | 0.8750 | [0.875, 0.875] | 50 | - |

Gates: all passed.

Template backend: guardrail pass rate is trivially high. Set ANTHROPIC_API_KEY or OPENAI_API_KEY and re-run `--stages agent` for a real number.

## Monitoring (PSI, ranker-train window vs test window)

2 features drifting (PSI > 0.25), 0 to watch. Top: job_age_days 2.3076, user_n_apps 0.0475, user_cold 0.0367, title_overlap 0.0367, user_days_since_last 0.034

Evidently not installed or failed: only PSI was computed.

## Model registry and promotion

MLflow registry: ranker v1, two-tower (ONNX) v1; lineage features 2069887abe7e, git ebdc3eb. Gate: **promoted to champion** (first registered model).

Retrain flag from drift: False.
