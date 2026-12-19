"""Kappa CDC pipeline: Kafka -> Delta Bronze/Silver -> MLlib -> Gold -> PostgreSQL."""
import argparse, json, os, time, uuid
from pathlib import Path
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F, types as T
from delta import configure_spark_with_delta_pip, DeltaTable
from src.generator import connection

ROOT = os.getenv("LAKE_ROOT", "/lake")
TOPIC = "bank.public.transactions"
FEATURES = ["log_amount", "amount_ratio", "tx_count_1h", "log_distance", "new_device", "is_international", "night"]
SCHEMA = T.StructType([
    T.StructField(n, t) for n,t in [
      ("tx_id",T.StringType()),("account_token",T.StringType()),("event_time",T.StringType()),
      ("amount",T.DoubleType()),("currency",T.StringType()),("channel",T.StringType()),
      ("country",T.StringType()),("avg_amount",T.DoubleType()),("tx_count_1h",T.IntegerType()),
      ("distance_km",T.DoubleType()),("new_device",T.IntegerType()),("is_international",T.IntegerType()),
      ("is_fraud",T.IntegerType())]])
ENVELOPE = T.StructType([T.StructField("after",SCHEMA),T.StructField("op",T.StringType())])
def spark_session():
    builder=(SparkSession.builder.master(os.getenv("SPARK_MASTER","local[2]")).appName("BankFraudAI")
      .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.shuffle.partitions","4")
      .config("spark.sql.session.timeZone","UTC")
      .config("spark.jars.ivy","/ivy")
      .config("spark.driver.memory","2g")
      .config("spark.ui.enabled","false"))
    s=configure_spark_with_delta_pip(builder,extra_packages=["org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"]).getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s

def upsert(spark, df, path, keys):
    if not DeltaTable.isDeltaTable(spark,path):
        df.write.format("delta").mode("overwrite").save(path)
    else:
        condition=" AND ".join(f"t.{k}=s.{k}" for k in keys)
        DeltaTable.forPath(spark,path).alias("t").merge(df.alias("s"),condition).whenNotMatchedInsertAll().execute()

def replace_scores(spark, df, path):
    if not DeltaTable.isDeltaTable(spark,path): df.write.format("delta").mode("overwrite").save(path)
    else:
        DeltaTable.forPath(spark,path).alias("t").merge(df.alias("s"),"t.tx_id=s.tx_id").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

def parse(raw):
    return (raw.withColumn("envelope",F.from_json("payload",ENVELOPE))
        .select("topic","partition","offset","ingested_at",F.col("envelope.op").alias("op"),"envelope.after.*")
        .withColumn("event_time",F.to_timestamp("event_time")))

def rule():
    valid=(F.col("op").isin("c","r") & F.col("tx_id").isNotNull() & F.col("account_token").isNotNull() &
      F.col("event_time").isNotNull() & (F.col("amount")>0) & (~F.isnan("amount")) & (F.col("amount")<1e9) &
      (F.col("avg_amount")>0) & (F.col("avg_amount")<1e9) & (F.col("distance_km")>=0) &
      (F.col("distance_km")<1e6) & F.col("tx_count_1h").between(0,10000) & F.col("new_device").isin(0,1) &
      F.col("is_international").isin(0,1) & F.col("channel").isin("CARD","WEB","ATM","MOBILE") &
      F.col("country").isin("MA","FR","ES","AE","GB") & (F.col("currency")=="MAD") &
      (F.col("is_fraud").isNull() | F.col("is_fraud").isin(0,1)))
    return F.coalesce(valid,F.lit(False))

def quality(df, root, batch):
    # GE legacy SparkDFDataset API pinned to 0.18.21. Store actual expectation results.
    from great_expectations.dataset import SparkDFDataset
    ge=SparkDFDataset(df)
    ge.expect_column_values_to_not_be_null("tx_id")
    ge.expect_column_values_to_not_be_null("account_token")
    ge.expect_column_values_to_not_be_null("event_time")
    ge.expect_column_values_to_not_be_null("amount")
    ge.expect_column_values_to_be_between("amount",min_value=0,max_value=1e9,strict_min=True,strict_max=True)
    ge.expect_column_values_to_be_in_set("currency",["MAD"])
    ge.expect_column_values_to_be_in_set("channel",["CARD","WEB","ATM","MOBILE"])
    ge.expect_column_values_to_be_in_set("new_device",[0,1])
    ge.expect_column_values_to_be_in_set("is_international",[0,1])
    ge.expect_column_values_to_be_between("tx_count_1h",min_value=0,max_value=10000)
    ge.expect_column_values_to_be_between("avg_amount",min_value=0,max_value=1e9,strict_min=True,strict_max=True)
    ge.expect_column_values_to_be_between("distance_km",min_value=0,max_value=1e6,strict_max=True)
    result=ge.validate()
    p=Path(root)/"quality"; p.mkdir(parents=True,exist_ok=True)
    (p/f"{batch}.json").write_text(json.dumps(result.to_json_dict(),default=str,indent=2))
    return bool(result.success)

def feature(df):
    return (df.withColumn("log_amount",F.log1p("amount"))
       .withColumn("amount_ratio",F.col("amount")/F.col("avg_amount"))
       .withColumn("log_distance",F.log1p("distance_km"))
       .withColumn("night",F.when(F.hour("event_time")<6,1).otherwise(0)))

def load_model(spark):
    from pyspark.ml import PipelineModel
    meta=json.loads((Path(ROOT)/"models"/"active.json").read_text())
    return PipelineModel.load(str(Path(ROOT)/"models"/meta["version"])),meta

def scores(df, model, meta):
    from pyspark.ml.functions import vector_to_array
    return (model.transform(feature(df)).withColumn("score",vector_to_array("probability")[1])
      .withColumn("alert",(F.col("score")>=meta["threshold"]).cast("int"))
      .withColumn("model_version",F.lit(meta["version"]))
      .withColumn("scored_at",F.current_timestamp())
      .select("tx_id","event_time","scored_at","amount","channel","country","score","alert","model_version"))

def publish(df):
    from psycopg2.extras import execute_values
    sql="""INSERT INTO scores (tx_id,event_time,scored_at,amount,channel,country,score,alert,model_version)
    VALUES %s ON CONFLICT (tx_id) DO UPDATE SET event_time=excluded.event_time,scored_at=excluded.scored_at,
    amount=excluded.amount,channel=excluded.channel,country=excluded.country,score=excluded.score,alert=excluded.alert,model_version=excluded.model_version"""
    with connection() as conn, conn.cursor() as cur:
        rows=[]
        for r in df.toLocalIterator():
            rows.append(tuple(r))
            if len(rows)>=1000: execute_values(cur,sql,rows); rows=[]
        if rows: execute_values(cur,sql,rows)

def cube(spark,root):
    spark.read.format("delta").load(root+"/gold/scores").createOrReplaceTempView("scored")
    agg=spark.sql("""SELECT date_trunc('hour',event_time) AS hour, channel, country,
        count(*) AS transactions, sum(alert) AS alerts, sum(amount) AS volume,
        sum(CASE WHEN alert=1 THEN amount ELSE 0 END) AS amount_at_risk
        FROM scored GROUP BY 1,2,3""")
    agg.write.format("delta").mode("overwrite").save(root+"/gold/cube")

def record_run(mode,received,valid,rejected,duplicates,seconds):
    with connection() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO pipeline_runs (run_id,mode,received,valid,rejected,duplicate_rows,duration_seconds) VALUES (%s,%s,%s,%s,%s,%s,%s)",
          (str(uuid.uuid4()),mode,received,valid,rejected,duplicates,seconds))

def consume(spark,root,mode,model=None,meta=None):
    source=(spark.readStream.format("kafka").option("kafka.bootstrap.servers",os.getenv("KAFKA_BOOTSTRAP","kafka:9092"))
       .option("subscribe",TOPIC).option("startingOffsets","earliest").option("failOnDataLoss","true")
       .option("maxOffsetsPerTrigger","20000").load()
       .select("topic","partition","offset",F.col("timestamp").alias("kafka_timestamp"),
               F.col("key").cast("string").alias("key"),F.col("value").cast("string").alias("payload"))
       .withColumn("ingested_at",F.current_timestamp()).withColumn("source",F.lit("postgres-cdc")))
    def process(raw,batch_id):
        start=time.monotonic()
        raw=raw.persist()
        try:
            received=raw.count()
            if not received: return
            upsert(spark,raw,root+"/bronze/transactions",["topic","partition","offset"])
            parsed=parse(raw).persist()
            try:
                quality(parsed,root,f"{mode}-{batch_id}")
                invalid=parsed.filter(~rule())
                rejected=invalid.count()
                if rejected:
                    upsert(spark,invalid.select("topic","partition","offset","ingested_at").withColumn("reason",F.lit("invalid_schema_or_domain")),
                        root+"/quarantine/transactions",["topic","partition","offset"])
                good=parsed.filter(rule()).drop("topic","partition","offset","op").dropDuplicates(["tx_id"]).persist()
                try:
                    valid=good.count()
                    duplicate_rows=received-rejected-valid
                    if DeltaTable.isDeltaTable(spark,root+"/silver/transactions"):
                        existing=spark.read.format("delta").load(root+"/silver/transactions").select("tx_id")
                        duplicate_rows+=good.join(existing,"tx_id","inner").count()
                    if valid:
                        upsert(spark,good,root+"/silver/transactions",["tx_id"])
                        if model:
                            # Read canonical silver rows to ensure retry/replay convergence.
                            canonical=spark.read.format("delta").load(root+"/silver/transactions").join(good.select("tx_id"),"tx_id","inner")
                            result=scores(canonical,model,meta).persist()
                            try:
                                replace_scores(spark,result,root+"/gold/scores")
                                cube(spark,root)
                                if mode!="replay": publish(result)
                            finally: result.unpersist()
                    if mode!="replay": record_run(mode,received,valid,rejected,duplicate_rows,time.monotonic()-start)
                    print(f"batch={batch_id} mode={mode} received={received} valid={valid} rejected={rejected} duplicates={duplicate_rows}",flush=True)
                finally: good.unpersist()
            finally: parsed.unpersist()
        finally: raw.unpersist()
    # Same checkpoint for ingestion and live means no duplicate historical reading.
    query=source.writeStream.foreachBatch(process).option("checkpointLocation",root+"/checkpoints/cdc")
    query=query.trigger(processingTime="5 seconds") if mode=="stream" else query.trigger(availableNow=True)
    q=query.start(); q.awaitTermination()

def train(spark):
    import mlflow, mlflow.spark
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.classification import RandomForestClassifier, LogisticRegression
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql.window import Window
    raw=spark.read.format("delta").load(ROOT+"/silver/transactions").filter(F.col("is_fraud").isNotNull())
    data=feature(raw).withColumn("label",F.col("is_fraud").cast("double"))
    data.write.format("delta").mode("overwrite").save(ROOT+"/gold/features")
    data=data.withColumn("split_rank",F.percent_rank().over(Window.orderBy("event_time","tx_id"))).persist()
    train=data.filter("split_rank < 0.6")
    val=data.filter("split_rank >= 0.6 AND split_rank < 0.8")
    test=data.filter("split_rank >= 0.8")
    counts=[x.count() for x in [train,val,test]]
    if any(n<20 for n in counts): raise ValueError("Not enough historical observations; seed at least 1000.")
    for split in [train,val,test]:
        if split.select("label").distinct().count()!=2: raise ValueError("Each time split needs both classes.")
    labels=train.groupBy("label").count().collect()
    weights={int(r.label):counts[0]/(2*r["count"]) for r in labels}
    train=train.withColumn("weight",F.when(F.col("label")==1,weights[1]).otherwise(weights[0]))
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI","http://mlflow:5000")); mlflow.set_experiment("BankFraudAI")
    evaluator=BinaryClassificationEvaluator(labelCol="label",metricName="areaUnderPR")
    roc=BinaryClassificationEvaluator(labelCol="label",metricName="areaUnderROC")
    models={"logistic":LogisticRegression(maxIter=40,regParam=.1,weightCol="weight"),
            "random_forest":RandomForestClassifier(numTrees=40,maxDepth=6,seed=42,weightCol="weight")}
    assembler=VectorAssembler(inputCols=FEATURES,outputCol="features")
    candidates=[]
    for name,est in models.items():
        model=Pipeline(stages=[assembler,est]).fit(train)
        pred=model.transform(val)
        ap=evaluator.evaluate(pred)
        candidates.append((ap,name,model))
        with mlflow.start_run(run_name=name+"-validation"):
            mlflow.log_params({"algorithm":name,"split":"chronological-60-20-20","features":",".join(FEATURES)})
            mlflow.log_metric("validation_pr_auc",ap)
    ap,name,model=max(candidates,key=lambda x:x[0])
    valpred=model.transform(val).select("label",vector_to_array("probability")[1].alias("score")).cache()
    def metrics(pred,th):
        r=pred.agg(*[F.sum(F.when(condition,1).otherwise(0)).alias(key) for key,condition in [
          ("tp",(F.col("label")==1)&(F.col("score")>=th)),("fp",(F.col("label")==0)&(F.col("score")>=th)),
          ("tn",(F.col("label")==0)&(F.col("score")<th)),("fn",(F.col("label")==1)&(F.col("score")<th))]]).first().asDict()
        p=r["tp"]/max(1,r["tp"]+r["fp"]); rec=r["tp"]/max(1,r["tp"]+r["fn"])
        return {**r,"precision":p,"recall":rec,"f1":2*p*rec/max(1e-12,p+rec),"accuracy":(r["tp"]+r["tn"])/sum(r.values())}
    threshold=max([i/20 for i in range(1,20)],key=lambda t:metrics(valpred,t)["f1"])
    valpred.unpersist()
    testpred=model.transform(test).cache()
    m=metrics(testpred.select("label",vector_to_array("probability")[1].alias("score")),threshold)
    m.update({"test_pr_auc":evaluator.evaluate(testpred),"test_roc_auc":roc.evaluate(testpred),"validation_pr_auc":ap})
    version=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")+"-"+name
    base=Path(ROOT)/"models"; base.mkdir(parents=True,exist_ok=True)
    model.write().overwrite().save(str(base/version))
    meta={"version":version,"algorithm":name,"threshold":threshold,"metrics":m,"split_counts":counts,
          "validation_candidates":{n:a for a,n,_ in candidates},"features":FEATURES,"dataset":"synthetic"}
    with mlflow.start_run(run_name="selected-"+name):
        mlflow.log_params({"model_version":version,"threshold":threshold,"algorithm":name,"dataset":"synthetic"})
        mlflow.log_metrics(m)
        mlflow.spark.log_model(model,"model")
        mlflow.log_dict(meta,"metrics.json")
    temp=base/"active.tmp"; temp.write_text(json.dumps(meta,indent=2)); temp.replace(base/"active.json")
    print(json.dumps(meta,indent=2),flush=True)
    testpred.unpersist(); data.unpersist()

def score_all(spark):
    model,meta=load_model(spark)
    df=scores(spark.read.format("delta").load(ROOT+"/silver/transactions"),model,meta).persist()
    try:
        replace_scores(spark,df,ROOT+"/gold/scores"); cube(spark,ROOT); publish(df)
    finally: df.unpersist()

def main():
    p=argparse.ArgumentParser()
    p.add_argument("mode",choices=["ingest","train","score","stream","replay","status"])
    p.add_argument("--expected",type=int,default=0)
    p.add_argument("--replay-id",default="v2")
    args=p.parse_args()
    if args.mode=="status":
        info=Path(ROOT)/"models"/"active.json"
        print(info.read_text() if info.exists() else "No active model yet"); return
    spark=spark_session()
    try:
        if args.mode=="ingest":
            for i in range(20):
                consume(spark,ROOT,"ingest")
                if not args.expected: break
                if DeltaTable.isDeltaTable(spark,ROOT+"/silver/transactions") and spark.read.format("delta").load(ROOT+"/silver/transactions").filter("is_fraud IS NOT NULL").count()>=args.expected: break
                time.sleep(5)
            else: raise RuntimeError("Historical CDC records did not arrive; inspect Debezium/Kafka.")
        elif args.mode=="train": train(spark)
        elif args.mode=="score": score_all(spark)
        elif args.mode=="stream": consume(spark,ROOT,"stream",*load_model(spark))
        elif args.mode=="replay":
            # New namespace and checkpoint, retained Kafka offsets, no writes to serving database.
            import re
            if not re.fullmatch(r"[A-Za-z0-9_-]+",args.replay_id): raise ValueError("Invalid replay ID")
            replay=ROOT+"/replays/"+args.replay_id
            if Path(replay+"/checkpoints/cdc").exists():
                raise ValueError("Use a new replay ID for a full replay.")
            model,meta=load_model(spark); meta={**meta,"threshold":min(.95,meta["threshold"]+.10)}
            consume(spark,replay,"replay",model,meta)
            for loc in ["silver/transactions","gold/scores"]:
                if DeltaTable.isDeltaTable(spark,replay+"/"+loc):
                    df=spark.read.format("delta").load(replay+"/"+loc)
                    print(loc,"rows",df.count())
                    if loc=="gold/scores": df.groupBy("alert").count().show()
            print("Replay isolated; altered threshold",meta["threshold"],"No change to production.")
    finally: spark.stop()
if __name__=="__main__": main()
