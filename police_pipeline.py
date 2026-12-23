"""Reproducible monthly crime/ASB analysis. No incident-level exports in public results."""
import argparse, csv, hashlib, json, os, platform, time
from pathlib import Path
from datetime import datetime, timezone
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

COLUMNS = ["Crime ID","Month","Reported by","Falls within","Longitude","Latitude",
           "Location","LSOA code","LSOA name","Crime type","Last outcome category","Context"]
NAMES = ["crime_id","month","force","falls_within","longitude","latitude",
         "location","lsoa_code","lsoa_name","category","outcome","context"]
FORCES = {"city-of-london":"City of London Police","cleveland":"Cleveland Police",
          "north-wales":"North Wales Police"}
MONTHS = pd.period_range("2025-11", "2026-10", freq="M").astype(str).tolist()
ASB = "Anti-social behaviour"
CATEGORIES = ["Anti-social behaviour","Bicycle theft","Burglary","Criminal damage and arson",
              "Drugs","Other crime","Other theft","Possession of weapons","Public order",
              "Robbery","Shoplifting","Theft from the person","Vehicle crime","Violence and sexual offences"]
KEYS = ["month","force","category"]

def pipeline(raw_dir, out, engine):
    out.mkdir(parents=True, exist_ok=True)
    logs=[]; checks=[]; cleaning=[]
    now=datetime.now(timezone.utc).isoformat()
    def stage(name, start, rows_in, rows_out, note=""):
        logs.append(dict(stage=name, rows_in=rows_in, rows_out=rows_out,
                         elapsed_seconds=round(time.perf_counter()-start,3), note=note))
        pd.DataFrame(logs).to_csv(out/"run_log.csv",index=False)
    def check(name,count,severity,detail=""):
        checks.append(dict(check=name, count=int(count), severity=severity, detail=detail))
    def save_checks():
        pd.DataFrame(checks).to_csv(out/"validation_log.csv",index=False)
    def ensure(ok,msg):
        if not ok:
            save_checks()
            raise ValueError(msg)
    t=time.perf_counter()
    files=sorted(raw_dir.glob("*-street.csv"))
    expected={f"{m}-{slug}-street.csv" for m in MONTHS for slug in FORCES}
    ensure({p.name for p in files}==expected,"Expected exactly all 36 selected month-force files")
    manifest=[]
    for p in files:
        with p.open(encoding="utf-8-sig",newline="") as stream:
            reader=csv.reader(stream)
            ensure(next(reader)==COLUMNS,f"Header mismatch: {p.name}")
            rowcount=0
            for line in reader:
                ensure(len(line)==len(COLUMNS),f"Malformed CSV row in {p.name}")
                rowcount+=1
        manifest.append(dict(file=p.name,bytes=p.stat().st_size,rows=rowcount,
                             sha256=hashlib.sha256(p.read_bytes()).hexdigest()))
    pd.DataFrame(manifest).to_csv(out/"input_manifest.csv",index=False)
    expected_rows=sum(r["rows"] for r in manifest)
    stage("01 inventory and schema",t,expected_rows,expected_rows,f"{len(files)} files, exact month-force coverage")
    t=time.perf_counter()
    if engine=="spark":
        from pyspark.sql import SparkSession, functions as F
        spark=SparkSession.builder.master("local[2]").appName("PoliceCrimePipeline").config("spark.sql.shuffle.partitions","8").config("spark.ui.enabled","false").config("spark.sql.ansi.enabled","false").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        raw=spark.read.option("header",True).option("mode","FAILFAST").csv([str(p.resolve()) for p in files]).toDF(*NAMES).withColumn("file",F.regexp_extract(F.input_file_name(),r"([^/]+)$",1)).cache()
        n=raw.count()
        version=spark.version
    else:
        raw=pd.concat([pd.read_csv(p,dtype="string").rename(columns=dict(zip(COLUMNS,NAMES))).assign(file=p.name) for p in files],ignore_index=True)
        n=len(raw); version=pd.__version__
    ensure(n==expected_rows,"Reader row count mismatch")
    stage("02 ingest",t,expected_rows,n,f"{engine} {version}")
    t=time.perf_counter()
    if engine=="spark":
        from pyspark.sql import functions as F
        # Compare record month and reporting force with the file name.
        mapping=F.create_map(*[x for slug,force in FORCES.items() for x in (F.lit(slug),F.lit(force))])
        expected_force=mapping[F.regexp_extract("file",r"^\d{4}-\d{2}-(.*)-street\.csv$",1)]
        coord_invalid=(F.col("longitude").isNotNull() & (~F.col("longitude").cast("double").between(-180,180) | F.col("longitude").cast("double").isNull())) | (F.col("latitude").isNotNull() & (~F.col("latitude").cast("double").between(-90,90) | F.col("latitude").cast("double").isNull()))
        exprs={
            "bad_required_or_period":F.col("month").isNull() | F.col("force").isNull() | F.col("category").isNull() | ~F.col("month").isin(MONTHS) | ~F.col("category").isin(CATEGORIES),
            "file_mismatch":(F.col("month")!=F.substring("file",1,7)) | (F.col("force")!=expected_force),
            "coordinate_invalid":coord_invalid,
            "coordinate_missing":F.col("longitude").isNull() | F.col("latitude").isNull(),
            "id_null":F.col("crime_id").isNull(),
            "outcome_null":F.col("outcome").isNull(),
            "context_null":F.col("context").isNull(),
            "lsoa_missing":F.col("lsoa_code").isNull(),
            "id_null_non_asb":F.col("crime_id").isNull() & (F.col("category")!=ASB),
            "outcome_null_non_asb":F.col("outcome").isNull() & (F.col("category")!=ASB),
            "force_mismatch":F.col("force")!=F.col("falls_within"),
        }
        quality=raw.agg(*[F.sum(F.when(expr,1).otherwise(0)).alias(key) for key,expr in exprs.items()]).first().asDict()
        dups=n-raw.select(*NAMES).distinct().count()
        identified=raw.filter(F.col("crime_id").isNotNull())
        groups=identified.groupBy("crime_id").agg(F.count("*").alias("n"),F.countDistinct(F.struct(*KEYS)).alias("key_versions"),F.countDistinct(F.struct("longitude","latitude","location","lsoa_code","lsoa_name","outcome")).alias("detail_versions"),*[F.first(k).alias(k) for k in KEYS]).cache()
        metrics=groups.agg(F.sum(F.col("n")-1).alias("repeat_excess"),F.sum(F.when(F.col("key_versions")>1,1).otherwise(0)).alias("conflicting_ids"),F.sum(F.when(F.col("key_versions")>1,F.col("n")).otherwise(0)).alias("conflict_rows"),F.sum(F.when(F.col("detail_versions")>1,1).otherwise(0)).alias("detail_conflicts")).first().asDict()
        with_id_dups=(n-quality["id_null"])-identified.select(*NAMES).distinct().count()
    else:
        q=raw
        expected_force=q.file.str.extract(r"^\d{4}-\d{2}-(.*)-street\.csv$",expand=False).map(FORCES)
        lon=pd.to_numeric(q.longitude,errors="coerce");lat=pd.to_numeric(q.latitude,errors="coerce")
        quality={
          "bad_required_or_period":int((q[KEYS].isna().any(axis=1)|~q.month.isin(MONTHS)|~q.category.isin(CATEGORIES)).sum()),
          "file_mismatch":int(((q.month!=q.file.str[:7])|(q.force!=expected_force)).sum()),
          "coordinate_invalid":int(((q.longitude.notna()&~lon.between(-180,180))|(q.latitude.notna()&~lat.between(-90,90))).sum()),
          "coordinate_missing":int(q[["longitude","latitude"]].isna().any(axis=1).sum()),
          "id_null":int(q.crime_id.isna().sum()),"outcome_null":int(q.outcome.isna().sum()),
          "context_null":int(q.context.isna().sum()),"lsoa_missing":int(q.lsoa_code.isna().sum()),
          "id_null_non_asb":int((q.crime_id.isna()&(q.category!=ASB)).sum()),
          "outcome_null_non_asb":int((q.outcome.isna()&(q.category!=ASB)).sum()),
          "force_mismatch":int((q.force!=q.falls_within).sum())}
        dups=int(q[NAMES].duplicated().sum())
        identified=q[q.crime_id.notna()]
        by=identified.groupby("crime_id",sort=False)
        versions=by[KEYS].nunique(dropna=False).max(axis=1)
        details=by[["longitude","latitude","location","lsoa_code","lsoa_name","outcome"]].nunique(dropna=False).max(axis=1)
        groups=by[KEYS].first().assign(n=by.size(),key_versions=versions)
        metrics=dict(repeat_excess=int(len(identified)-len(groups)),conflicting_ids=int((versions>1).sum()),conflict_rows=int(groups.loc[versions>1,"n"].sum()),detail_conflicts=int((details>1).sum()))
        with_id_dups=int(identified[NAMES].duplicated().sum())
    fatal={"bad_required_or_period","file_mismatch","coordinate_invalid","id_null_non_asb","force_mismatch"}
    for k,v in quality.items():
        check(k,v,"STOP" if k in fatal else "WARN" if v else "PASS")
    check("identical_full_row_excess",dups,"WARN","Includes ID-less ASB records")
    check("identical_with_id_excess",with_id_dups,"WARN")
    check("identical_without_id_excess",dups-with_id_dups,"WARN","Cannot safely deduplicate ASB by these fields")
    for k,v in metrics.items():check(k,v,"WARN" if v else "PASS")
    save_checks()
    ensure(not any(quality[k] for k in fatal),"One or more fatal validation checks failed")
    stage("03 validate",t,n,n,"Missing IDs expected for ASB; check repeated IDs and keys")
    t=time.perf_counter()
    if engine=="spark":
        unique=groups.filter(F.col("key_versions")==1).select(*KEYS).withColumn("record_kind",F.lit("identified crime"))
        asb=raw.filter(F.col("crime_id").isNull()).select(*KEYS).withColumn("record_kind",F.lit("ASB record"))
        silver=unique.unionByName(asb).cache(); clean_n=silver.count()
    else:
        unique=groups.loc[groups.key_versions==1,KEYS].assign(record_kind="identified crime")
        asb=raw.loc[raw.crime_id.isna(),KEYS].assign(record_kind="ASB record")
        silver=pd.concat([unique,asb],ignore_index=True); clean_n=len(silver)
    extra_removed=n-clean_n-metrics["conflict_rows"]
    ensure(clean_n==n-extra_removed-metrics["conflict_rows"],"Clean row reconciliation failed")
    cleaning=[
        ("Repeated ID with consistent month, force and category",extra_removed,"Collapse to one analytical record per ID; do not choose conflicting location/outcome."),
        ("ID with contradictory analytical key",metrics["conflict_rows"],"Exclude every row for that ID from analytical output; report for source investigation."),
        ("ID-less anti-social behaviour",quality["id_null"],"Retain as published records; identical fields are not proof of duplicate incidents."),
        ("Missing coordinates or LSOA",quality["coordinate_missing"],"Retain eligible records in non-location analysis; no imputation."),
        ("Empty context",quality["context_null"],"Drop column from analytical schema; no record deletion."),
        ("Missing outcomes",quality["outcome_null"],"No outcome-based inference; field omitted from analytical schema."),
    ]
    pd.DataFrame(cleaning,columns=["issue","affected_rows","decision"]).to_csv(out/"cleaning_log.csv",index=False)
    stage("04 clean",t,n,clean_n,f"{extra_removed} excess copies collapsed; {metrics['conflict_rows']} conflicting rows excluded")
    t=time.perf_counter()
    # Aggregation by dimensions produces a small, safe analytical table.
    if engine=="spark":
        gold=silver.groupBy(*KEYS,"record_kind").count().orderBy(*KEYS).toPandas().rename(columns={"count":"records"})
        silver.write.mode("overwrite").parquet(str((out/"silver_private").resolve()))
        stored=spark.read.parquet(str((out/"silver_private").resolve())).count()
    else:
        gold=silver.groupby(KEYS+["record_kind"],dropna=False).size().reset_index(name="records").sort_values(KEYS)
        silver.to_parquet(out/"silver_private.parquet",index=False,compression="snappy")
        stored=len(pd.read_parquet(out/"silver_private.parquet"))
    ensure(stored==clean_n,"Parquet read-back count mismatch")
    ensure(int(gold.records.sum())==clean_n,"Aggregate count mismatch")
    gold.to_parquet(out/"gold_summary.parquet",index=False,compression="snappy")
    gold.to_csv(out/"gold_summary.csv",index=False)
    stage("05 transform and store",t,clean_n,len(gold),"Silver Parquet round-trip verified; Gold counts sum to Silver")
    t=time.perf_counter()
    monthly=gold.groupby("month").records.sum()
    category=gold.groupby("category").records.sum().sort_values(ascending=False)
    force=gold.groupby("force").records.sum()
    cross=gold.groupby(["force","category"]).records.sum().unstack(fill_value=0)
    # Force mix uses proportions, not misleading crime-rate comparisons.
    shares=cross.div(cross.sum(axis=1),axis=0)*100
    plt.rcParams.update({"font.size":11,"axes.spines.top":False,"axes.spines.right":False,"figure.facecolor":"white"})
    palette=["#176B87","#E08A33","#4C956C","#8A6BBE","#A1A7B3"]
    fig,ax=plt.subplots(figsize=(8,3.55)); ax.plot(monthly.index,monthly.values,marker="o",color=palette[0],linewidth=2.3)
    ax.set_ylim(0,monthly.max()*1.15); ax.set_ylabel("Records"); ax.set_xticks(range(len(monthly)),[pd.Period(m).strftime("%b %y") for m in monthly.index],rotation=45,ha="right"); ax.grid(axis="y",alpha=.22); ax.set_title("Monthly analytical records (crime and ASB)",loc="left",weight="bold")
    for i in [int(monthly.values.argmin()),int(monthly.values.argmax())]:
        ax.annotate(f"{monthly.iloc[i]:,}",(i,monthly.iloc[i]),xytext=(0,9),textcoords="offset points",ha="center",fontsize=9)
    fig.tight_layout(); fig.savefig(out/"figure1_monthly.png",dpi=180); plt.close(fig)
    fig,ax=plt.subplots(figsize=(8,3.5)); top=category.head(6).sort_values(); bars=ax.barh(top.index,top.values,color=palette[0]);ax.bar_label(bars,labels=[f"{v:,}" for v in top],padding=4,fontsize=9);ax.set_xlim(0,top.max()*1.23); ax.set_xlabel("Analytical records");ax.set_title("Six largest recorded categories",loc="left",weight="bold");ax.grid(axis="x",alpha=.18);fig.tight_layout();fig.savefig(out/"figure2_categories.png",dpi=180);plt.close(fig)
    topcats=category.head(3).index.tolist(); mix=shares[topcats].copy();mix["All other categories"]=100-mix.sum(axis=1)
    fig,ax=plt.subplots(figsize=(8,3.35)); mix.index=[s.replace(" Police","") for s in mix.index];mix.plot(kind="barh",stacked=True,color=palette[:4],ax=ax,width=.58);ax.set_xlim(0,100);ax.set_xlabel("Share of analytical records (%)");ax.set_title("Category composition by reporting force",loc="left",weight="bold");ax.legend(loc="upper center",bbox_to_anchor=(.5,-.22),ncol=2,fontsize=8,frameon=False)
    for container in ax.containers:
        labels=[f"{v:.0f}%" if v>=8 else "" for v in container.datavalues];ax.bar_label(container,labels=labels,label_type="center",fontsize=9,color="white" if container==ax.containers[0] else "#17212A")
    fig.tight_layout();fig.savefig(out/"figure3_mix.png",dpi=180,bbox_inches="tight");plt.close(fig)
    stats=dict(run_start_utc=now, engine=engine,engine_version=version,python=platform.python_version(),pandas=pd.__version__,matplotlib=matplotlib.__version__,raw_files=len(files),raw_bytes=sum(r["bytes"] for r in manifest),raw_rows=n,clean_rows=clean_n,collapsed=extra_removed,excluded=metrics["conflict_rows"],validation={**quality,**metrics,"identical_full":dups,"identical_with_id":with_id_dups},monthly={k:int(v) for k,v in monthly.items()},category={k:int(v) for k,v in category.items()},force={k:int(v) for k,v in force.items()},shares=shares.round(2).to_dict(orient="index"),gold_rows=len(gold))
    (out/"results.json").write_text(json.dumps(stats,indent=2))
    stage("06 analyse and visualise",t,len(gold),len(gold),"3 figures produced; aggregation reconciled")
    if engine=="spark":spark.stop()
    print(json.dumps(stats,indent=2))

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--raw",type=Path,required=True)
    parser.add_argument("--out",type=Path,default=Path("outputs"))
    parser.add_argument("--engine",choices=["spark","pandas"],default="spark")
    args=parser.parse_args()
    pipeline(args.raw,args.out,args.engine)
