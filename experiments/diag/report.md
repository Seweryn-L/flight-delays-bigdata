# Delay classifier diagnostics (os-b)

Reproduced with `python experiments/diag/run_analysis.py` (Spark `local[2]`, same split and GBT hyperparameters as `batch/train.py`: train months 1–9, test 10–12, `maxIter=30`, `maxDepth=5`, class weights on train only).

Data: `RPBD/data/raw/flights/flights.parquet`, `RPBD/data/raw/weather/weather_hourly.csv`. Five airports with October numeric BTS codes mapped to IATA. Label: `DEPARTURE_DELAY > 15`, cancelled flights removed.

## 1. Test AUC (threshold-independent)

| Scope | AUC | Test rows | Delay rate |
|-------|-----|-----------|------------|
| **Overall** | **0.631** | 306,756 | 16.3% |
| ATL | 0.635 | 94,150 | 14.5% |
| ORD | 0.607 | 77,580 | 17.0% |
| DFW | 0.616 | 59,999 | 16.4% |
| JFK | 0.689 | 24,162 | 17.9% |
| LAX | 0.616 | 50,865 | 18.1% |

Cluster reference (full wsad): AUC **0.629** — within run-to-run noise of this local retrain (**0.631**).

Train set: 744,268 on-time / 195,001 delayed (**20.8%** positive). Test delay rate is lower (16.3%), which partly explains weak recall at default threshold.

## 2. Threshold sweep (AUC unchanged)

ROC AUC uses ranking scores (`rawPrediction` / probabilities), not the 0/1 decision threshold, so **AUC is identical** for every threshold.

| Setting | Threshold | Precision | Recall | F1 (positive) |
|---------|-----------|-----------|--------|---------------|
| Spark default | 0.50 | 0.294 | 0.257 | 0.274 |
| **Max F1 (sweep 0.000–1.000)** | **0.384** | **0.223** | **0.588** | **0.323** |

Tuning threshold is the largest **cheap** gain for F1 (+0.05 absolute vs 0.5) but trades precision for recall; it does **not** improve AUC.

## 3. Feature ablation (test AUC)

| Feature set | Test AUC | Δ vs full |
|-------------|----------|-----------|
| Full (9 features) | 0.631 | — |
| Calendar only (airport, hour, dow, month) | 0.569 | −0.062 |
| Drop `temperature_2m` | 0.611 | −0.020 |
| Drop `precipitation` | 0.617 | −0.014 |
| Drop `wind_gusts_10m` | 0.622 | −0.009 |
| Drop `cloud_cover` | 0.622 | −0.009 |
| Drop `wind_speed_10m` | 0.625 | −0.006 |

**Weather vs calendar:** adding all five weather fields improves AUC by **+0.061** over calendar-only (0.569 → 0.631). Weather is real signal, not noise, but it is **secondary** to time and airport effects.

GBT grouped importances (full model): **month** (0.20) ≈ **hour** (0.19) > **airport** (0.15) > **temperature_2m** (0.13) > **day_of_week** (0.10) > **cloud_cover** (0.09) > precipitation / wind (~0.04 each).

## 4. Verdict

### Why the model is weak

1. **Features are coarse proxies for congestion.** Hour, month, and airport encode typical delay pressure but not flight-specific state (carrier, inbound aircraft, crew, ATC program, gate).
2. **Weather is hourly and mild in 2015.** It helps ranking (+6 AUC points) yet cannot explain most minute-level operational delays.
3. **Class imbalance and a colder test season** (~16% vs ~21% delayed in train) hurt default-threshold precision/recall even when AUC is modestly above random.
4. **Per-airport spread** (ORD ~0.61, JFK ~0.69) shows the global model misses airport-specific dynamics that richer features would capture.

### Biggest honest gains (no label leakage, no test-month statistics)

| Lever | Expected effect |
|-------|-----------------|
| Threshold tuned on **train** or validation (e.g. ~0.38 here) | F1 ~0.32 vs ~0.27 at 0.5; AUC unchanged |
| Keep weather (especially temperature + cloud) | ~+0.06 AUC vs calendar-only |
| **Train-only** historical delay rate by `(airport, hour, dow)` or `(airport, hour)` | Often +0.02–0.05 AUC in similar DOT setups; still no airline / tail number |
| Extra **non-leaking** Open-Meteo fields (e.g. visibility, weather code) | Small incremental AUC; visibility was dropped from v1 contract |
| Stronger model / tuning (depth, trees) | Diminishing returns; ablation shows feature ceiling, not underfitting alone |

### What cannot reach AUC 0.70 on this contract

With **only** airport, calendar, and hourly weather — and without airline, route, prior-leg delay, or any `*_DELAY` / operational-time columns — **AUC ~0.63–0.66 is a realistic ceiling**. Passing **0.70** would require features the streaming product deliberately excludes (carrier, aircraft rotation, NAS status) or would imply leakage.

**Bottom line:** The current GBT is near the ceiling for the frozen feature set. Weather is worth keeping (+6 AUC points). Threshold tuning fixes F1 somewhat; reaching **0.70 AUC** needs new **allowed** inputs (e.g. train-only baseline rates, visibility) or accepting that the project target exceeds what static schedule + weather can explain.
