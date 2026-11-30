from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

KAFKA_SERVER = "kafka:29092"
TOPIC = "patient_vitals"
JDBC_URL = "jdbc:postgresql://postgres:5432/patients"
DB_PROPS = {
    "user": "monitor",
    "password": "monitor123",
    "driver": "org.postgresql.Driver",
    "tcpKeepAlive": "true",
    "socketTimeout": "60"
}
SUPPORTED_SCHEMA = 1
TS_FMT = "yyyy-MM-dd HH:mm:ss"
LAB_UNITS = {"ANC": "cells/uL", "WBC": "10^3/uL", "HGB": "g/dL", "PLT": "10^3/uL"}

spark = (SparkSession.builder.appName("PatientMonitoring")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

c = F.col

schema = StructType([
    StructField("event_id", StringType()),
    StructField("schema_version", IntegerType()),
    StructField("event_type", StringType()),
    StructField("patient_id", StringType()),
    StructField("session_id", StringType()),
    StructField("source_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("published_at", StringType()),
    # vital
    StructField("temperature", DoubleType()),
    StructField("heart_rate", IntegerType()),
    StructField("blood_pressure", StringType()),
    StructField("oxygen_level", IntegerType()),
    # nursing
    StructField("pain_level", IntegerType()),
    StructField("nausea_level", IntegerType()),
    # lab
    StructField("metric", StringType()),
    StructField("value", DoubleType()),
    StructField("unit", StringType()),
    StructField("result_reported_at", StringType()),
])

# 1) القراءة من Kafka
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_SERVER)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "latest")
       .load())

parsed = (raw.select(c("value").cast("string").alias("raw_json"),
                     F.from_json(c("value").cast("string"), schema).alias("d"))
          .select("raw_json", c("d").isNotNull().alias("json_ok"), "d.*"))

df = (parsed
      .withColumn("reading_time", F.to_timestamp("timestamp", TS_FMT))
      .withColumn("published_ts", F.to_timestamp("published_at", TS_FMT))
      .withColumn("reported_ts", F.to_timestamp("result_reported_at", TS_FMT))
      .withColumn("systolic_bp", F.split("blood_pressure", "/").getItem(0).cast("int"))
      .withColumn("diastolic_bp", F.split("blood_pressure", "/").getItem(1).cast("int")))


# 2) التحقق: كل رسالة بتاخد reason (null = سليمة)
def bad(cond):
    """True لو الشرط false أو null (يعني القيمة ناقصة)."""
    return F.coalesce(~cond, F.lit(True))


is_vital = c("event_type") == "vital"
is_nursing = c("event_type") == "nursing"
is_lab = c("event_type") == "lab"
unit_map = F.create_map(*[x for k, v in LAB_UNITS.items() for x in (F.lit(k), F.lit(v))])

reason = (
    F.when(~c("json_ok"), "malformed_json")
    .when(c("event_id").isNull(), "missing_event_id")
    .when(c("patient_id").isNull() | c("session_id").isNull(), "missing_patient_or_session")
    .when(bad(c("schema_version") == SUPPORTED_SCHEMA), "unsupported_schema")
    .when(bad(c("event_type").isin("vital", "nursing", "lab")), "unknown_event_type")
    .when(bad(c("patient_id").rlike(r"^P(00[1-9]|010)$")), "unknown_patient")
    .when(bad(c("session_id") == F.concat(F.lit("S-"), c("patient_id"), F.lit("-01"))), "unknown_session")
    .when(c("reading_time").isNull(), "bad_timestamp")
    # vitals
    .when(is_vital & bad(c("temperature").between(30, 45)), "invalid_temperature")
    .when(is_vital & bad(c("heart_rate").between(20, 250)), "invalid_heart_rate")
    .when(is_vital & bad(c("oxygen_level").between(50, 100)), "invalid_oxygen")
    .when(is_vital & bad(c("systolic_bp").between(60, 250) & c("diastolic_bp").between(30, 150)),
          "invalid_blood_pressure")
    # nursing
    .when(is_nursing & bad(c("pain_level").between(0, 10)), "invalid_pain")
    .when(is_nursing & bad(c("nausea_level").between(0, 10)), "invalid_nausea")
    # lab
    .when(is_lab & bad(c("metric").isin(*LAB_UNITS.keys())), "unknown_lab_metric")
    .when(is_lab & bad(c("unit") == F.element_at(unit_map, c("metric"))), "invalid_unit")
    .when(is_lab & bad(c("value").between(0, 100000)), "invalid_lab_value")
    .when(is_lab & c("reported_ts").isNull(), "bad_lab_timestamp")
)

tagged = df.withColumn("reason", reason)

# 3) تصنيف الخطورة (للـ vitals بس)
is_critical = (c("temperature") >= 38.5) | (c("heart_rate") >= 120) | (c("oxygen_level") <= 91)
is_warning = (c("temperature") >= 37.8) | (c("heart_rate") >= 100) | (c("oxygen_level") <= 95)

VITAL_COLS = ["event_id", "schema_version", "event_type", "patient_id", "session_id", "source_id",
              "reading_time", "published_at", "temperature", "heart_rate", "systolic_bp",
              "diastolic_bp", "oxygen_level", "risk_level", "alert_status", "detected_risk"]
NURSING_COLS = ["event_id", "schema_version", "patient_id", "session_id", "source_id",
                "recorded_at", "published_at", "pain_level", "nausea_level"]
LAB_COLS = ["event_id", "schema_version", "patient_id", "session_id", "source_id", "metric",
            "value", "unit", "result_reported_at", "published_at"]


def run_sql(sql):
    """بينفذ SQL مباشرة على Postgres عن طريق JDBC بتاع Spark ويرجّع عدد الصفوف."""
    jvm = spark._sc._gateway.jvm
    conn = jvm.java.sql.DriverManager.getConnection(JDBC_URL, DB_PROPS["user"], DB_PROPS["password"])
    try:
        stmt = conn.createStatement()
        n = stmt.executeUpdate(sql)
        stmt.close()
        return n
    finally:
        conn.close()


def save(df_, staging, target, cols):
    """يكتب في staging وينقل لـ target مع ON CONFLICT DO NOTHING. يرجّع عدد الصفوف الجديدة فعلاً."""
    if not df_.head(1):
        return 0
    (df_.dropDuplicates(["event_id"]).coalesce(1).write.mode("overwrite").option("truncate", "true")
        .jdbc(JDBC_URL, staging, properties=DB_PROPS))
    col_list = ", ".join(cols)
    return run_sql(f"INSERT INTO {target} ({col_list}) SELECT {col_list} FROM {staging} "
                   f"ON CONFLICT (event_id) DO NOTHING")


# 4) الكتابة في PostgreSQL
def write_batch(batch_df, batch_id):
    batch_df.persist()
    try:
        received = batch_df.count()
        if received == 0:
            return

        rejected_df = batch_df.filter(c("reason").isNotNull())
        valid_df = batch_df.filter(c("reason").isNull())
        rejected = rejected_df.count()
        valid = received - rejected

        if rejected:
            (rejected_df.coalesce(1).select(c("reason"),
                                c("patient_id"),
                                c("event_type"),
                                F.coalesce(c("raw_json"), F.lit("")).alias("raw_message"))
                .write.mode("append").jdbc(JDBC_URL, "rejected_events", properties=DB_PROPS))

        vitals = (valid_df.filter(c("event_type") == "vital")
                  .withColumn("risk_level", F.when(is_critical, "Critical").when(is_warning, "Warning").otherwise("Normal"))
                  .withColumn("alert_status", c("risk_level") == "Critical")
                  .withColumn("detected_risk", F.concat_ws(", ",
                      F.when(c("temperature") >= 37.8, F.lit("High temperature")),
                      F.when(c("heart_rate") >= 100, F.lit("High heart rate")),
                      F.when(c("oxygen_level") <= 95, F.lit("Low oxygen"))))
                  .withColumn("published_at", c("published_ts"))
                  .select(*VITAL_COLS))

        nursing = (valid_df.filter(c("event_type") == "nursing")
                   .withColumn("recorded_at", c("reading_time"))
                   .withColumn("published_at", c("published_ts"))
                   .select(*NURSING_COLS))

        labs = (valid_df.filter(c("event_type") == "lab")
                .withColumn("result_reported_at", c("reported_ts"))
                .withColumn("published_at", c("published_ts"))
                .select(*LAB_COLS))

        accepted = (save(vitals, "stg_vitals", "patient_readings", VITAL_COLS)
                    + save(nursing, "stg_nursing", "nursing_reports", NURSING_COLS)
                    + save(labs, "stg_labs", "lab_results", LAB_COLS))
        duplicate = valid - accepted

        run_sql(f"""INSERT INTO pipeline_counters (metric, value) VALUES
                    ('received', {received}), ('accepted', {accepted}),
                    ('rejected', {rejected}), ('duplicate', {duplicate})
                    ON CONFLICT (metric) DO UPDATE
                    SET value = pipeline_counters.value + EXCLUDED.value""")

        print(f"Batch {batch_id}: received={received} accepted={accepted} "
              f"rejected={rejected} duplicate={duplicate}")
    finally:
        batch_df.unpersist()


query = (tagged.writeStream
         .foreachBatch(write_batch)
         .option("checkpointLocation", "/tmp/checkpoint")
         .trigger(processingTime="5 seconds")
         .start())

query.awaitTermination()