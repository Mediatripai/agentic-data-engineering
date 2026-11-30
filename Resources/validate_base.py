from pathlib import Path
import os,sys,json,ast,tempfile,shutil
ROOT=Path(__file__).resolve().parents[1];os.chdir(ROOT);sys.path.insert(0,str(ROOT/'Includes'))
import nbformat
for p in ROOT.rglob('*.ipynb'):
 n=nbformat.read(p,as_version=4);nbformat.validate(n)
 for cell in n.cells:
  if cell.cell_type=='code':ast.parse(cell.source)
import c2
print('All notebook schemas and syntax passed',flush=True)
files=[ROOT/'00_Environment_Check.ipynb']+sorted(ROOT.glob('*_Demo.ipynb'))+sorted((ROOT/'Solutions').glob('*.ipynb'))
for p in files:
 print('RUN',p.name,flush=True);ns={'__name__':'__main__'}
 for cell in json.loads(p.read_text())['cells']:
  if cell['cell_type']=='code':exec(compile(''.join(cell['source']),str(p),'exec'),ns)
 # Reuse the single Spark context for speed. Separate notebook namespaces still isolate variables.
print('PASS',len(files),'executable notebooks',flush=True)
# Failure assertions beyond notebook happy paths.
for bad in [('run_shell',{}),('inspect_data',{'query':'x'}),('search_documents',{'query':7})]:
 try:c2.dispatch(*bad)
 except (ValueError,TypeError):pass
 else:raise AssertionError('Invalid tool arguments accepted')
assert c2.agent(max_steps=1)['status']=='step_budget_exhausted'
try:c2.chunks(c2.documents()['documents'],size=10,overlap=10)
except ValueError:pass
else:raise AssertionError('Invalid chunking accepted')
folder=Path(tempfile.mkdtemp());shutil.copytree(c2.DATA/'documents',folder/'docs');folder=folder/'docs'
c2.build_index(folder=folder);(folder/'water.md').unlink();c2.build_index(folder=folder)
assert not c2.search('water conservation leaks',source='water.md')
c2.build_index();assert c2.evaluate()['passed']==4
p=c2.RUN/'published'/'summary.json';before=p.read_bytes();original=c2.metrics();changed=dict(original,total_kwh=999);c2.atomic(c2.RUN/'metrics.json',changed)
try:c2.stage()
except ValueError:pass
else:raise AssertionError('Bad metrics accepted')
assert p.read_bytes()==before;c2.atomic(c2.RUN/'metrics.json',original)
print('PASS invalid tools, budgets, chunk boundaries, stale-source removal, bad-metrics publication preservation',flush=True)
c2.session().stop()
