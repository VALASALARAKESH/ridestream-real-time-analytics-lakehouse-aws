import json
from pathlib import Path
for p in Path('infrastructure').glob('*.json'):
    d=json.loads(p.read_text()); assert 'Resources' in d, p
    print(f'{p}: valid JSON; CloudFormation service validation still required')
