from pathlib import Path
import zipfile,difflib,hashlib,json
out=Path(__file__).resolve().parent
root=out.parent
formal=root/'mongodb-optimizer/results/phase_4_3_formal'
f=next(formal.glob('*.mdown'))
with zipfile.ZipFile(root/'checkpoints/phase_4_2_approved_design_checkpoint.zip') as z:
    p=next(p for p in z.namelist() if 'Document 09' in p)
    a=z.read(p); b=f.read_bytes()
    print(len(a),len(b),hashlib.sha256(a).hexdigest(),hashlib.sha256(b).hexdigest())
    for line in list(difflib.unified_diff(a.decode('utf-8-sig').splitlines(),b.decode('utf-8-sig').splitlines(),n=0))[:40]: print(ascii(line[:400]))
print(json.loads((formal/'formal_experiment_spec.json').read_text())['document_09_snapshot'])
with zipfile.ZipFile(root/'checkpoints/phase_4_2_approved_design_checkpoint.zip') as z:
    a=z.read(next(p for p in z.namelist() if 'Document 09' in p))
    b=f.read_bytes()
    assert a.replace(b'\r\n',b'\n')==b.replace(b'\r\n',b'\n')
    proof=dict(protocol_sha256=hashlib.sha256(b).hexdigest(),checkpoint_member_sha256=hashlib.sha256(a).hexdigest(),identical_after_line_ending_normalization=True)
before=json.loads((out/'preservation_before.json').read_text())
assert all(hashlib.sha256((root/p).read_bytes()).hexdigest()==v for p,v in before.items())
proof.update(identical_files=len(before),formal_files=sum('phase_4_3_formal' in p for p in before))
(out/'preservation_result.json').write_text(json.dumps(proof,indent=2))
