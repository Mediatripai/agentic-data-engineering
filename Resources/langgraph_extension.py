"""Actual optional LangGraph graph with a durable SQLite checkpointer."""
from pathlib import Path
import sys,sqlite3
from typing import TypedDict
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'Includes'))
import c2

def run(thread_id='langgraph_demo'):
    from langgraph.graph import StateGraph, START, END
    from langgraph.checkpoint.sqlite import SqliteSaver
    class State(TypedDict,total=False):
        metrics:dict
        staged:dict
    def inspect(state):return {'metrics':c2.metrics()}
    def prepare(state):return {'staged':c2.stage()}
    builder=StateGraph(State);builder.add_node('inspect',inspect);builder.add_node('prepare',prepare)
    builder.add_edge(START,'inspect');builder.add_edge('inspect','prepare');builder.add_edge('prepare',END)
    with SqliteSaver.from_conn_string(str(c2.RUN/'langgraph.sqlite')) as saver:
        graph=builder.compile(checkpointer=saver,interrupt_before=['prepare'])
        config={'configurable':{'thread_id':thread_id}}
        if not graph.get_state(config).values:graph.invoke({},config)
        # Caller explicitly resumes this read/stage-only graph; publication is not a node.
        result=graph.invoke(None,config)
        return {'result':result,'checkpoint_values':graph.get_state(config).values}
