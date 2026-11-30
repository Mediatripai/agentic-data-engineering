"""Explicit actual-model capstone. Requires host Ollama and pre-downloaded models."""
from pathlib import Path
import sys,json
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'Includes'))
import c2
try:
    c2.lake()
    print('Real embedding index:',c2.build_index(provider='ollama'))
    report=c2.evaluate(provider='ollama',live=True)
    print('Actual model smoke evaluation:',report)
    if report['passed']!=report['cases']:raise ValueError('Live source/abstention checks failed. Review before proceeding.')
    result=c2.agent(live=True,provider='ollama')
    print('Actual agent result:',result)
    staged=c2.stage(provider='ollama',live_evaluation=True)
    print('Inspect this live-evaluated artifact and complete human review:',staged)
    print('No publication was performed. Automated citation/source checks do not prove factual correctness.')
finally:
    from pyspark.sql import SparkSession
    active=SparkSession.getActiveSession()
    if active:active.stop()
