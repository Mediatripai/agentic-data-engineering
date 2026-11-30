"""Loopback-only FastAPI interface. No publication or arbitrary query endpoints."""
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'Includes'))
import c2
from fastapi import FastAPI, HTTPException, Query
app=FastAPI(title='Coming Earth Course 2 - Synthetic Local Demo')
@app.get('/health')
def health():return {'status':'ok','synthetic':True}
@app.get('/metrics')
def metrics():
    try:return c2.metrics()
    except RuntimeError as e:raise HTTPException(status_code=503,detail=str(e))
@app.get('/search')
def search(q:str=Query(min_length=1,max_length=2000)):
    try:return c2.search(q)
    except (RuntimeError,ValueError) as e:raise HTTPException(status_code=400,detail=str(e))
@app.get('/ask')
def ask(q:str=Query(min_length=1,max_length=2000)):
    try:return c2.answer(q)
    except (RuntimeError,ValueError) as e:raise HTTPException(status_code=400,detail=str(e))
