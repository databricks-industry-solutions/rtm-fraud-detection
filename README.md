# Databricks Real-Time Mode Solution Accelerator: Fraud Detection

[![Databricks](https://img.shields.io/badge/Databricks-Solution_Accelerator-FF3621?style=for-the-badge&logo=databricks)](https://databricks.com)
[![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-Enabled-00A1C9?style=for-the-badge)](https://docs.databricks.com/en/data-governance/unity-catalog/index.html)
[![Real-Time Mode](https://img.shields.io/badge/Real--Time_Mode-Sub_300ms-00C851?style=for-the-badge)](https://docs.databricks.com/aws/en/structured-streaming/real-time.html)

Score every payment **before it settles**, on the Databricks Data Intelligence Platform, with Spark Structured Streaming
**Real-Time Mode**: sub-second latency, the same Spark APIs, and no separate streaming engine.

This accelerator gives you **two complete architectures** for the same problem. Pick the one that fits your team; each
has its own notebooks, bundle and fraud console app.

![Fraud console](images/app_console.gif)

## Two ways to build it

| | **[DIY Real-Time Mode](diy/)** | **[Feature Views + Model Serving](feature_views/)** |
|---|---|---|
| How a payment is decided | In-stream: a Spark Real-Time Mode job keeps per-customer state, applies rules and a model, and writes the decision | At request time: a route-optimized Model Serving scorer looks up features that Real-Time Mode pipelines keep fresh |
| You own | Stateful logic (`transformWithState`), rules, model, sinks | Feature definitions and the model |
| Databricks manages | The Lakebase streaming sink | Feature pipelines (Real-Time Mode), online store, point-in-time training sets, serving |
| Compute | Classic (Real-Time Mode); serverless pipeline variant included | Serverless |
| Where decisions land | Lakebase (`rtm_diy.decisions`, with reasons) and Kafka topics | Returned by the scorer to the calling application |
| Measured (dev workspace) | Event → decision in Lakebase: p50 54 ms, p99 111 ms | Scorer p95 47 ms; event → feature committed p95 about 60 ms |
| Choose it when | You need arbitrary stateful logic, explainable rules, decisions as a stream, full control of the pipeline | You want governed, reusable features, point-in-time training and request/response scoring with less code to run |

| DIY architecture | Feature Views architecture |
|---|---|
| ![DIY architecture](images/diy_architecture.gif) | ![Feature Views architecture](images/fv_architecture.gif) |

## Repository layout

| Path | Purpose |
|---|---|
| [`getting_started/`](getting_started/) | `00_Introduction`, `RTM_00_Quick_Start` (Real-Time Mode check, no Kafka), optional `compare_tracks_benchmark` |
| [`diy/`](diy/) | Track A: notebooks, serverless variant, DIY console app, its own bundle |
| [`feature_views/`](feature_views/) | Track B: notebooks, Feature Views console app, its own bundle |
| [`contracts/payment_event.schema.json`](contracts/payment_event.schema.json) | The payment event both tracks produce and consume (checked by tests in each track) |
| `scripts/` | `deploy_app.sh <diy\|feature_views>`, `grant_app_access.py`, `cleanup.sh` |
| `tests/` | Core and contract tests (`uv run --with pyspark --with pytest pytest tests`) |

## Quick start

1. Run [`getting_started/RTM_00_Quick_Start`](getting_started/RTM_00_Quick_Start.py) on a Real-Time Mode cluster
   (DBR 19.x, Dedicated, Photon off) to confirm Real-Time Mode works in your workspace.
2. Pick a track and follow its README: [`diy/`](diy/README.md) or [`feature_views/`](feature_views/README.md). Each is
   deployed on its own:

   ```bash
   cd diy            && databricks bundle deploy -t dev -p <profile> --var warehouse_id=<id> --var ...
   cd feature_views  && databricks bundle deploy -t dev -p <profile> --var warehouse_id=<id> --var ...
   ```

Both tracks use the same variable names and defaults (catalog, schema, Kafka connection, topic), so you can deploy both
against the same topic and compare them with `getting_started/compare_tracks_benchmark`.

Common prerequisites: a Unity Catalog workspace, a Kafka cluster with a Unity Catalog Kafka connection and service
credential (the code uses Amazon MSK with IAM), Lakebase, and a SQL warehouse for the console. All data is synthetic.

## Cleanup

```bash
bash scripts/cleanup.sh diy -t dev -p <profile>             # or: feature_views
```

## References

- [Real-Time Mode](https://docs.databricks.com/aws/en/structured-streaming/real-time.html) ·
  [reference](https://docs.databricks.com/aws/en/structured-streaming/real-time/reference)
- [transformWithState](https://docs.databricks.com/aws/en/stateful-applications/) ·
  [Lakebase streaming sink](https://docs.databricks.com/aws/en/structured-streaming/lakebase)
- [Feature Views](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views) ·
  [Feature Store streams](https://docs.databricks.com/aws/en/machine-learning/feature-store/streams)

## Authors

- **Sixuan He** ([sixuan.he@databricks.com](mailto:sixuan.he@databricks.com)): DIY track
- **Navneeth Nair** ([navneeth.nair@databricks.com](mailto:navneeth.nair@databricks.com)): DIY track
- **Tian Tan** ([tian.tan@databricks.com](mailto:tian.tan@databricks.com)): Feature Views track and fraud console

## Contributing

We welcome contributions. See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## Security

Please review [SECURITY.md](SECURITY.md).

## License

&copy; 2026 Databricks, Inc. All rights reserved.

The source in this project is provided subject to the [Databricks License](https://databricks.com/db-license-source).
Third-party libraries are subject to the licenses below.

| Package | License | Copyright |
|---------|---------|-----------|
| confluent-kafka | Apache 2.0 | Confluent Inc. |
| aws-msk-iam-sasl-signer-python | Apache 2.0 | Amazon.com, Inc. |
| psycopg | LGPL 3.0 | Daniele Varrazzo |
| pandas | BSD 3-Clause | AQR Capital Management |
| scikit-learn | BSD 3-Clause | The scikit-learn developers |
| lightgbm / xgboost / optuna (Feature Views track) | MIT / Apache 2.0 / MIT | Their respective authors |
| databricks-sdk, databricks-feature-engineering | Apache 2.0 / Databricks License | Databricks, Inc. |

Each console's Node dependencies are listed in its `app/package.json`. Run a license check before publishing.

## Support

1. Check the [Databricks documentation](https://docs.databricks.com)
2. Open an issue in this repository
3. Contact Databricks support if you're a customer
