from pathlib import Path
import hashlib,json,sys,zipfile
out=Path(__file__).resolve().parent
root=out.parent
project=root/'mongodb-optimizer'
formal=project/'results/phase_4_3_formal'
def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()
trees=[formal,project/'results/phase_4_1_pilots',root/'research',root/'checkpoints',project/'src',project/'benchmarks',*root.glob('audit*')]
paths={p for tree in trees if tree!=out for p in tree.rglob('*') if p.is_file() and '__pycache__' not in p.parts}
paths.update([project/'README.md',project/'scripts/run_phase_4_3_formal.py'])
hashes={str(p.relative_to(root)):digest(p) for p in sorted(paths)}
before=out/'preservation_before.json'
if sys.argv[1]=='before':
    assert not before.exists()
    before.write_text(json.dumps(hashes,indent=2))
else:
    assert hashes==json.loads(before.read_text())
    print(len(hashes),'identical files')
    with zipfile.ZipFile(root/'checkpoints/phase_4_2_approved_design_checkpoint.zip') as z:
        members=[x for x in z.namelist() if 'Document 09' in x]
        print('protocol checkpoint',[(x,z.read(x)==next(formal.glob('*.mdown')).read_bytes()) for x in members])
