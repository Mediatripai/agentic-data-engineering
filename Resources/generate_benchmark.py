"""Explicit opt-in performance exercise; never invoked by base notebooks."""
from pathlib import Path
import sys,argparse,time
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'Includes'))
import c2
p=argparse.ArgumentParser();p.add_argument('--rows',type=int,default=1000000);p.add_argument('--partitions',type=int,default=4);a=p.parse_args()
if not 1<=a.rows<=100000000 or not 1<=a.partitions<=64:raise ValueError('rows 1..100000000, partitions 1..64')
s=c2.session()
try:
    from pyspark.sql import functions as F
    df=s.range(a.rows).withColumn('city_id',(F.col('id')%100).cast('int')).withColumn('kwh',(F.col('id')%500).cast('double'))
    output=c2.RUN/'benchmark'/f'rows_{a.rows}_partitions_{a.partitions}'
    start=time.perf_counter();df.repartition(a.partitions).write.mode('overwrite').parquet(str(output))
    loaded=s.read.parquet(str(output));loaded.groupBy('city_id').agg(F.sum('kwh')).show(5)
    print({'rows':a.rows,'seconds':time.perf_counter()-start,'bytes':sum(x.stat().st_size for x in output.rglob('*') if x.is_file()),'output':str(output)})
finally:s.stop()
