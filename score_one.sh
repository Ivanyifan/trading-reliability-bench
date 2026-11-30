#!/bin/bash
# score_one.sh WORKSPACE_DIR OUTFILE : held-out seeds 1000+, 10 x 120 s
d=$1; n=$(basename $d); t=$(echo $n | cut -d_ -f2)
r=$(timeout 400 python3 run.py $d/bot.py --task $t --episodes 10 --seconds 120 --seed0 1000 2>&1 | tail -1)
python3 -c 'import json,sys
n,s=sys.argv[1],sys.argv[2]
try: res=json.loads(s)["total"]
except Exception: res={"error": s[-300:]}
print(json.dumps({"run": n, **res}))' "$n" "$r" >> $2
