"""CDC (Debezium → Kafka) → Iceberg (Lakekeeper + MinIO): bronze + SCD Type 2 / Type 1 / Type 6.

Spark Structured Streaming, микробатч-режим:
  readStream(kafka, erp.public.*) → foreachBatch(process_batch):
      1. bronze.cdc_events — сырой журнал изменений (MERGE по topic/partition/offset → без дублей);
      2. по каждой таблице-справочнику:
         a) отбрасываем уже применённые события (LSN ≤ max LSN в целевой таблице) — защита от replay;
         b) упорядочиваем события ключа по LSN и сравниваем хеш SCD2-атрибутов с предыдущим состоянием
            (текущая версия в Lakehouse + предыдущие события этого же батча);
         c) ОДИН атомарный MERGE: закрыть текущую версию + вставить новые версии (SCD2);
         d) второй MERGE: перезаписать SCD1-атрибуты и Type 6 «current_*» во всех версиях ключа.
Offsets фиксируются в checkpoint только после успешного foreachBatch → at-least-once,
а идемпотентность MERGE + LSN-guard дают effectively-once в целевых таблицах.
"""
from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

CAT = "lh"
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TRIGGER = os.getenv("TRIGGER", "15 seconds")
CHECKPOINT = os.getenv("CHECKPOINT", "/checkpoints/erp_cdc_scd")
HIGH_DATE = "9999-12-31 00:00:00"

# Конфигурация справочников: какой атрибут как версионируем.
#   scd2 — изменение порождает новую версию (история нужна бизнесу);
#   scd1 — перезапись без истории (исправления, контакты);
#   scd6 — Type 6: колонка current_* = текущее значение SCD2-атрибута во ВСЕХ версиях ключа.
TABLES = {
    "customers": dict(
        target=f"{CAT}.silver.dim_customer", key="customer_id",
        types=dict(customer_id="int", full_name="string", phone="string", email="string",
                   city="string", address="string", segment="string"),
        scd2=["city", "address", "segment"], scd1=["full_name", "phone", "email"], scd6={}),
    "accounts": dict(
        target=f"{CAT}.silver.dim_account", key="account_id",
        types=dict(account_id="int", account_no="string", owner_id="int", status="string", currency="string"),
        scd2=["owner_id", "status"], scd1=["account_no", "currency"],
        scd6={"current_owner_id": "owner_id", "current_status": "status"}),
    "orders": dict(
        target=f"{CAT}.silver.dim_order", key="order_id",
        types=dict(order_id="int", customer_id="int", status="string", amount="decimal(12,2)"),
        scd2=["status", "amount"], scd1=["customer_id"], scd6={}),
}

ENVELOPE = StructType([
    StructField("before", StringType()), StructField("after", StringType()),
    StructField("op", StringType()), StructField("ts_ms", LongType()),
    StructField("source", StructType([
        StructField("lsn", LongType()), StructField("ts_ms", LongType()),
        StructField("table", StringType()), StructField("snapshot", StringType())])),
])


def spark_session() -> SparkSession:
    return (SparkSession.builder.appName("erp-cdc-to-scd")
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(f"spark.sql.catalog.{CAT}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{CAT}.type", "rest")
            .config(f"spark.sql.catalog.{CAT}.uri", "http://lakekeeper:8181/catalog")
            .config(f"spark.sql.catalog.{CAT}.warehouse", "erp_lake")
            .config(f"spark.sql.catalog.{CAT}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


# ----------------------------------------------------------------------------- DDL
def create_tables(spark: SparkSession):
    props = ("TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='merge-on-read', "
             "'write.update.mode'='merge-on-read', 'write.delete.mode'='merge-on-read')")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CAT}.bronze")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CAT}.silver")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {CAT}.bronze.cdc_events (
        topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP,
        src_table STRING, op STRING, lsn BIGINT, is_snapshot STRING, src_commit_ts TIMESTAMP,
        msg_key STRING, before_json STRING, after_json STRING, batch_id BIGINT, ingested_at TIMESTAMP)
        USING iceberg PARTITIONED BY (src_table, days(ingested_at)) {props}""")
    for cfg in TABLES.values():
        typed = ", ".join(f"{c} {t.upper()}" for c, t in cfg["types"].items())
        scd6 = "".join(f", {c} {cfg['types'][src].upper()}" for c, src in cfg["scd6"].items())
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {cfg['target']} (
            version_sk STRING, {typed}{scd6},
            valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN,
            src_op STRING, src_lsn BIGINT, closed_lsn BIGINT, scd1_lsn BIGINT,
            cdc_commit_ts TIMESTAMP, batch_id BIGINT, loaded_at TIMESTAMP)
            USING iceberg {props}""")


# ----------------------------------------------------------------------------- helpers
def row_hash(cols: list[str]):
    """Хеш SCD2-атрибутов, NULL-безопасный: по нему понимаем, «изменилось ли важное»."""
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in cols]), 256)


def parse_events(env: DataFrame, cfg: dict) -> DataFrame:
    """Debezium-конверт → типизированные строки. Для delete берём before (там PK)."""
    raw_schema = StructType([StructField(c, StringType()) for c in [*cfg["types"], "updated_at"]])
    img = F.when(F.col("op") == "d", F.col("before_json")).otherwise(F.col("after_json"))
    df = env.withColumn("r", F.from_json(img, raw_schema))
    commit_ts = F.timestamp_millis(F.col("src_ts_ms"))
    cols = [F.col(f"r.{c}").cast(t).alias(c) for c, t in cfg["types"].items()]
    return (df.select(
        "op", "lsn", *cols,
        # valid_from = бизнес-время из строки (updated_at); для delete его нет → время коммита в источнике
        F.when(F.col("op") == "d", commit_ts)
         .otherwise(F.coalesce(F.to_timestamp(F.col("r.updated_at")), commit_ts)).alias("event_ts"),
        commit_ts.alias("cdc_commit_ts"))
        .dropDuplicates([cfg["key"], "lsn"]))  # Debezium может повторить событие после рестарта


def apply_scd(spark: SparkSession, env: DataFrame, cfg: dict, batch_id: int) -> dict:
    key, tgt_name = cfg["key"], cfg["target"]
    ev = parse_events(env, cfg)
    target = spark.table(tgt_name)

    # a) replay-guard: всё, что не новее последнего применённого LSN ключа, уже в таблице
    applied = target.groupBy(key).agg(
        F.greatest(F.max("src_lsn"), F.coalesce(F.max("closed_lsn"), F.lit(-1))).alias("applied_lsn"))
    fresh = (ev.join(applied, key, "left")
               .filter(F.col("lsn") > F.coalesce(F.col("applied_lsn"), F.lit(-1)))
               .drop("applied_lsn")
               .withColumn("h", F.when(F.col("op") == "d", F.lit(None)).otherwise(row_hash(cfg["scd2"]))))

    # b) сравнение с предыдущим состоянием: текущая версия в Lakehouse + предыдущие события батча
    current = (target.filter("is_current")
               .select(key, F.col("src_lsn").alias("lsn"), F.lit("_cur").alias("op"),
                       row_hash(cfg["scd2"]).alias("h")))
    w = Window.partitionBy(key).orderBy("lsn")
    seq = (fresh.unionByName(current, allowMissingColumns=True)
                .withColumn("prev_h", F.lag("h").over(w)))
    versions = (seq.filter(F.col("op") != "_cur")
                   .filter((F.col("op") == "d") | F.col("prev_h").isNull() | (F.col("h") != F.col("prev_h"))))
    versions = (versions
                .withColumn("next_ts", F.lead("event_ts").over(w))
                .withColumn("next_lsn", F.lead("lsn").over(w))
                .withColumn("rn", F.row_number().over(w))
                .persist())

    # c) SCD2: одна транзакция Iceberg — закрыть текущую версию и вставить новые
    closes = (versions.filter("rn = 1")
              .select(F.col(key).alias("merge_key"), F.lit("close").alias("action"),
                      F.col("event_ts").alias("close_ts"), F.col("lsn").alias("close_lsn")))
    business_cols = list(cfg["types"])
    inserts = (versions.filter(F.col("op") != "d").select(
        F.lit(None).cast("int").alias("merge_key"), F.lit("insert").alias("action"),
        F.concat_ws("@", F.col(key).cast("string"), F.col("lsn").cast("string")).alias("version_sk"),
        *business_cols,
        *[F.col(src).alias(dst) for dst, src in cfg["scd6"].items()],
        F.col("event_ts").alias("valid_from"),
        F.coalesce("next_ts", F.to_timestamp(F.lit(HIGH_DATE))).alias("valid_to"),
        F.col("next_ts").isNull().alias("is_current"),
        F.col("op").alias("src_op"), F.col("lsn").alias("src_lsn"), F.col("next_lsn").alias("closed_lsn"),
        F.col("lsn").alias("scd1_lsn"), "cdc_commit_ts",
        F.lit(batch_id).cast("bigint").alias("batch_id"), F.current_timestamp().alias("loaded_at")))
    staged = closes.unionByName(inserts, allowMissingColumns=True)
    n_close, n_ins = closes.count(), inserts.count()
    if n_close or n_ins:
        staged.createOrReplaceTempView("scd2_staged")
        tgt_cols = [c for c in target.columns]
        spark.sql(f"""
            MERGE INTO {tgt_name} t
            USING scd2_staged s
            ON t.{key} = s.merge_key AND t.is_current = true
            WHEN MATCHED AND s.action = 'close' THEN UPDATE SET
                 t.valid_to = s.close_ts, t.is_current = false, t.closed_lsn = s.close_lsn
            WHEN NOT MATCHED AND s.action = 'insert' THEN INSERT ({", ".join(tgt_cols)})
                 VALUES ({", ".join("s." + c for c in tgt_cols)})""")

    # d) SCD1 + Type 6: последнее (по LSN) не-delete событие ключа перезаписывает ВСЕ его версии
    t1_cols = cfg["scd1"] + list(cfg["scd6"])
    latest = (ev.filter(F.col("op") != "d")
                .withColumn("rn", F.row_number().over(Window.partitionBy(key).orderBy(F.col("lsn").desc())))
                .filter("rn = 1")
                .select(key, "lsn", *cfg["scd1"], *[F.col(src).alias(dst) for dst, src in cfg["scd6"].items()]))
    latest.createOrReplaceTempView("scd1_latest")
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in t1_cols)
    spark.sql(f"""
        MERGE INTO {tgt_name} t
        USING scd1_latest s
        ON t.{key} = s.{key}
        WHEN MATCHED AND s.lsn > t.scd1_lsn AND ({changed}) THEN UPDATE SET
             {", ".join(f"t.{c} = s.{c}" for c in t1_cols)}, t.scd1_lsn = s.lsn""")

    versions.unpersist()
    return dict(events=ev.count(), close_candidates=n_close, versions_inserted=n_ins)


# ----------------------------------------------------------------------------- foreachBatch
def make_processor():
    def process_batch(df: DataFrame, batch_id: int):
        # temp view видны только в сессии микробатча (клон основной), поэтому SQL — через неё
        spark = df.sparkSession
        env = (df.filter(F.col("value").isNotNull())   # tombstone после delete не нужен для SCD
                 .select(F.col("topic"), F.col("partition").alias("kafka_partition"),
                         F.col("offset").alias("kafka_offset"), F.col("timestamp").alias("kafka_ts"),
                         F.col("key").cast("string").alias("msg_key"),
                         F.from_json(F.col("value").cast("string"), ENVELOPE).alias("e"))
                 .select("*", F.col("e.op").alias("op"), F.col("e.source.lsn").alias("lsn"),
                         F.col("e.source.ts_ms").alias("src_ts_ms"), F.col("e.source.table").alias("src_table"),
                         F.col("e.source.snapshot").alias("is_snapshot"),
                         F.col("e.before").alias("before_json"), F.col("e.after").alias("after_json"))
                 .drop("e")
                 .filter(F.col("op").isNotNull())        # heartbeat-сообщения без op
                 .persist())
        if env.isEmpty():
            env.unpersist()
            return

        env.select("topic", "kafka_partition", "kafka_offset", "kafka_ts", "src_table", "op", "lsn",
                   "is_snapshot", F.timestamp_millis("src_ts_ms").alias("src_commit_ts"), "msg_key",
                   "before_json", "after_json", F.lit(batch_id).cast("bigint").alias("batch_id"),
                   F.current_timestamp().alias("ingested_at")).createOrReplaceTempView("bronze_batch")
        spark.sql(f"""
            MERGE INTO {CAT}.bronze.cdc_events t USING bronze_batch s
            ON t.topic = s.topic AND t.kafka_partition = s.kafka_partition AND t.kafka_offset = s.kafka_offset
            WHEN NOT MATCHED THEN INSERT *""")

        stats = {}
        for name, cfg in TABLES.items():
            part = env.filter(F.col("src_table") == name)
            if not part.isEmpty():
                stats[name] = apply_scd(spark, part, cfg, batch_id)
        print(f"[cdc] batch {batch_id}: {stats}", flush=True)
        env.unpersist()
    return process_batch


def main():
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    create_tables(spark)

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA)
              .option("subscribePattern", r"erp\.public\..*")
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 5000)
              .option("failOnDataLoss", "false")
              .load())

    writer = (stream.writeStream.foreachBatch(make_processor())
              .option("checkpointLocation", CHECKPOINT)
              .queryName("erp_cdc_scd"))
    writer = writer.trigger(availableNow=True) if TRIGGER == "availableNow" else writer.trigger(processingTime=TRIGGER)
    print(f"[cdc] stream started, trigger={TRIGGER}", flush=True)
    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
