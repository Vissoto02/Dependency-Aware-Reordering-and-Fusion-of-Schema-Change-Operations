import hashlib, json, subprocess, sys
from pathlib import Path
from bson import BSON
from pymongo import MongoClient
out = Path(__file__).resolve().parent
root = out.parent
files = subprocess.check_output(["git","ls-files","-co","--exclude-standard","-z"], cwd=root).decode().split("\0")
hashes = {f:hashlib.sha256((root/f).read_bytes()).hexdigest() for f in files if f and not f.startswith(out.name+"/") and (root/f).is_file()}
with MongoClient() as c:
    dbs = {n:sorted(c[n].list_collection_names()) for n in sorted(c.list_database_names())}
    env = hashlib.sha256(b"".join(BSON.encode(x) for x in c.sco_research_dev.env_check.find().sort("_id"))).hexdigest()
data = dict(files=hashes,dbs=dbs,env=env)
(out/(sys.argv[1]+".json")).write_text(json.dumps(data,sort_keys=True))
print(len(hashes),dbs,env)
if sys.argv[1]=="after":
    assert data==json.loads((out/"before.json").read_text())
