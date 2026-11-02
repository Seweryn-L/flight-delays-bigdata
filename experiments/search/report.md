# Model search — departure delay > 15 min (person B)

## Setup

| Item | Value |
|------|--------|
| Spark | `local[2]`, PySpark 3.5.3 |
| Data | `RPBD/data/raw/flights/flights.parquet` + `weather_hourly.csv` |
| Airports | ATL, ORD, DFW, JFK, LAX (numeric BTS IDs mapped) |
| Label | `DEPARTURE_DELAY > 15`, cancelled flights dropped |
| Features | airport, hour, day_of_week, month, temperature_2m, wind_speed_10m, wind_gusts_10m, precipitation, cloud_cover |
| Split | train months 1–9, test months 10–12 (no train on test months) |
| Sample | stratified by `month`, ~100k joined rows (99 626), all 12 months present |
| Test rows | 24 323 (Oct–Dec 2015 slice of the sample) |

**Note:** Metrics below are on the **stratified sample only**, not a full-data retrain. The existing full-data baseline (GBT depth 5, ~30 trees) reported **AUC 0.629** and **positive F1 0.272 @ 0.5** on all training rows.

## Results (sorted by test AUC)

| Model | maxDepth | maxIter | class weights | AUC | F1 @ 0.5 | F1 @ best thr | best thr |
|-------|----------|---------|---------------|-----|----------|---------------|----------|
| **GBT** | **3** | **50** | **no** | **0.629** | **0.031** | **0.321** | **0.15** |
| GBT | 3 | 50 | yes | 0.626 | 0.243 | 0.319 | 0.37 |
| GBT | 3 | 20 | no | 0.624 | 0.015 | 0.316 | 0.15 |
| GBT | 5 | 20 | no | 0.619 | 0.051 | 0.313 | 0.15 |
| LogisticRegression (L2) | — | 100 | no | 0.618 | 0.042 | 0.314 | 0.22 |
| GBT | 3 | 20 | yes | 0.617 | 0.249 | 0.311 | 0.38 |
| LogisticRegression (L2) | — | 100 | yes | 0.617 | 0.312 | 0.313 | 0.51 |
| GBT | 5 | 50 | no | 0.615 | 0.075 | 0.313 | 0.14 |
| GBT | 5 | 20 | yes | 0.614 | 0.243 | 0.311 | 0.33 |
| RandomForest (50 trees) | 12 | 50 | no | 0.613 | 0.029 | 0.310 | 0.16 |
| GBT | 5 | 50 | yes | 0.609 | 0.263 | 0.310 | 0.34 |
| RandomForest (50 trees) | 12 | 50 | yes | 0.602 | 0.176 | 0.307 | 0.31 |
| GBT | 8 | 20 | yes | 0.589 | 0.260 | 0.299 | 0.33 |
| GBT | 8 | 50 | yes | 0.584 | 0.252 | 0.296 | 0.29 |
| GBT | 8 | 20 | no | 0.577 | 0.107 | 0.298 | 0.14 |
| GBT | 8 | 50 | no | 0.572 | 0.123 | 0.293 | 0.10 |

## Top two (by test AUC on the sample)

### 1. GBT — depth 3, maxIter 50, no class weights

- **AUC:** 0.629  
- **Positive F1 @ threshold 0.5:** 0.031  
- **Positive F1 @ best threshold (0.15):** 0.321  

Unweighted GBT scores highest AUC but default 0.5 threshold is poor on the imbalanced label; lowering the threshold on validation/production scores is needed for recall.

### 2. GBT — depth 3, maxIter 50, with class weights

- **AUC:** 0.626  
- **Positive F1 @ threshold 0.5:** 0.243  
- **Positive F1 @ best threshold (0.37):** 0.319  

Nearly the same AUC with much better F1 at 0.5; best trade-off if the pipeline must keep a fixed 0.5 cutoff.

## Takeaways

- Shallow GBT (**depth 3**) beats depth 5/8 on this sample; depth 8 overfits (AUC ≤ 0.59).
- **maxIter 50** slightly helps depth-3 GBT vs 20 trees.
- RandomForest and LogisticRegression import and run in Spark 3.5 but do not beat the best GBT on AUC.
- Recommended next step for person B: retrain **GBT maxDepth=3, maxIter=50** on full months 1–9; choose **class weights** if deployment stays at threshold **0.5**, otherwise tune threshold (~0.15–0.20) on a validation slice.

Reproduce: `python experiments/search/run_search.py` (see `results.json`).
