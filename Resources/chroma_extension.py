"""Actual optional Chroma integration; uses explicit vectors, no model downloads."""
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'Includes'))
import c2

def demo(provider='hash'):
    import chromadb
    from chromadb.config import Settings
    parts=c2.chunks(c2.documents()['documents']);vectors=c2.embed([x['text'] for x in parts],provider)
    client=chromadb.PersistentClient(path=str(c2.RUN/'chroma'),settings=Settings(anonymized_telemetry=False))
    name='course2_'+c2.digest(c2.index_id(provider))[:12]
    # A complete rebuild makes deletion/update semantics explicit for this small exercise.
    existing={x if isinstance(x,str) else x.name for x in client.list_collections()}
    if name in existing:client.delete_collection(name)
    collection=client.create_collection(name,metadata={'hnsw:space':'cosine'})
    collection.add(ids=[x['id'] for x in parts],documents=[x['text'] for x in parts],embeddings=vectors,
       metadatas=[{'source':x['source'],'page':x['page'],'file_hash':x['file_hash']} for x in parts])
    return collection.query(query_embeddings=c2.embed(['water conservation leaks'],provider),n_results=2)
