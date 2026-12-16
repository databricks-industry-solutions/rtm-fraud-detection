# Databricks notebook source
# MAGIC %md
# MAGIC # Real-Time Mode Solutions Accelerator: Fraud Detection
# MAGIC
# MAGIC ## The problem
# MAGIC
# MAGIC Fraud detection demands sub-second latency: a fraudulent payment must be stopped *before* it settles.
# MAGIC Historically that meant licensing a **separate streaming engine** outside the data platform, which adds cost,
# MAGIC operational complexity and another tool to maintain. Micro-batch processing can't meet the latency, so teams end
# MAGIC up running two stacks.
# MAGIC
# MAGIC ## The solution: two complete architectures
# MAGIC
# MAGIC [**Real-Time Mode**](https://www.databricks.com/blog/announcing-general-availability-real-time-mode-apache-spark-structured-streaming-databricks)
# MAGIC brings sub-second, end-to-end latency to Spark Structured Streaming on the same platform. This accelerator shows
# MAGIC **two ways** to build real-time fraud scoring with it. Each track has its own notebooks, bundle and console app.
# MAGIC
# MAGIC | | **DIY Real-Time Mode** (`diy/`) | **Feature Views + Model Serving** (`feature_views/`) |
# MAGIC |---|---|---|
# MAGIC | Decision | In-stream: per-customer state, rules and a model in a Real-Time Mode job | At request time: a route-optimized scorer on features kept fresh by Real-Time Mode pipelines |
# MAGIC | You own | Stateful logic, rules, model, sinks | Feature definitions, model |
# MAGIC | Databricks manages | Lakebase streaming sink | Feature pipelines, online store, point-in-time training, serving |
# MAGIC | Compute | Classic (serverless pipeline variant included) | Serverless |
# MAGIC | Choose it when | You need arbitrary stateful logic, explainable rules, decisions as a stream | You want governed reusable features and request/response scoring with less to run |
# MAGIC
# MAGIC Both tracks produce and consume the same payment event (`contracts/payment_event.schema.json`, Kafka key
# MAGIC `customer_id`), with the same fraud scenarios: card testing, account takeover, amount spikes, and legit
# MAGIC look-alikes. All data is synthetic.
# MAGIC
# MAGIC ## What's in each track
# MAGIC
# MAGIC **DIY (`diy/`)**
# MAGIC - `01_rules_kafka`: Kafka → per-customer `transformWithState` state (5-minute velocity, 10-minute spend, 30-day amount
# MAGIC   profile, destinations seen; TTL) → explainable rules → decisions routed to Kafka topics.
# MAGIC - `02_ml_lakebase`: a model trained on a batch replica of the streaming features, scored in-stream; decisions and
# MAGIC   state written to Lakebase by the managed streaming sink.
# MAGIC - `03_scoring_service`: the long-running service the DIY console starts and stops.
# MAGIC - `app/`: the DIY console (live decisions with reasons, customer state, payment → decision in Lakebase).
# MAGIC
# MAGIC **Feature Views (`feature_views/`)**
# MAGIC - `part1_batch/`: synthetic data, batch Feature Views, point-in-time training, promotion gates, route-optimized scorer.
# MAGIC - `part2_realtime/`: Kafka Stream, Real-Time Mode streaming features (Rolling, Sawtooth), CustomUDF on-demand
# MAGIC   features, real-time scorer and Feature Serving.
# MAGIC - `app/`: the Feature Views console (scorer and Feature Serving p95, freshness, payment → servable feature).
# MAGIC
# MAGIC ## Getting started
# MAGIC
# MAGIC 1. **Quick Start:** run `RTM_00_Quick_Start` (next to this notebook) on a Real-Time Mode cluster: DBR 19.x,
# MAGIC    Dedicated access mode, Photon off, `spark.databricks.streaming.realTimeMode.enabled true`.
# MAGIC 2. **Pick a track** and follow its README (`diy/README.md` or `feature_views/README.md`). Each deploys on its own:
# MAGIC    `cd diy && databricks bundle deploy -t dev ...` or `cd feature_views && databricks bundle deploy -t dev ...`.
# MAGIC 3. **Optional:** deploy both on the same topic and run `compare_tracks_benchmark` to compare their freshness.
# MAGIC
# MAGIC ## Prerequisites
# MAGIC
# MAGIC - A Unity Catalog workspace (classic compute for DIY; serverless for Feature Views).
# MAGIC - A Kafka cluster with a Unity Catalog **Kafka connection** and **service credential** (the code uses Amazon MSK
# MAGIC   with IAM), reachable from the compute you use.
# MAGIC - Lakebase. No SQL warehouse: the console apps read their customer pool from a file in a Unity Catalog volume.
# MAGIC
# MAGIC ## References
# MAGIC
# MAGIC - [Real-Time Mode](https://docs.databricks.com/aws/en/structured-streaming/real-time.html) ·
# MAGIC   [reference](https://docs.databricks.com/aws/en/structured-streaming/real-time/reference)
# MAGIC - [Stateful applications with transformWithState](https://docs.databricks.com/aws/en/stateful-applications/)
# MAGIC - [Lakebase streaming sink](https://docs.databricks.com/aws/en/structured-streaming/lakebase)
# MAGIC - [Feature Views](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views) ·
# MAGIC   [Feature Store streams](https://docs.databricks.com/aws/en/machine-learning/feature-store/streams)
