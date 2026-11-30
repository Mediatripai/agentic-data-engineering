from pathlib import Path
import sys,argparse
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'Includes'))
import c2
p=argparse.ArgumentParser();p.add_argument('--run-id',default='cli_demo');args=p.parse_args()
try:print(c2.workflow(args.run_id))
finally:
    from pyspark.sql import SparkSession
    s=SparkSession.getActiveSession()
    if s:s.stop()
