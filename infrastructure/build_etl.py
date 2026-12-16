"""Bundle only the existing pure CSV and DQ helpers, plus the demo contract."""
import ast
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def bundle():
    contract = json.loads((ROOT/'producer/contract.json').read_text())
    approved = {b['batch']: b['manifest_sha256'] for b in
                json.loads((ROOT/'tests/batch-reference.json').read_text())['batches']}
    src = (ROOT/'producer/batches.py').read_text(encoding='utf8')
    names = {'require','digest','encoded','header','read','info','metadata','valid','inspect','dq'}
    selected = [n for n in ast.parse(src).body if isinstance(n, (ast.Import, ast.ImportFrom))
                or isinstance(n, ast.Assign) and getattr(n.targets[0], 'id', '') in ('T', 'PLAN')
                or isinstance(n, ast.FunctionDef) and n.name in names]
    parts = [f'C = {contract!r}', f'APPROVED = {approved!r}']
    parts.extend(ast.get_source_segment(src, n) for n in selected)
    parts.append((ROOT/'glue/etl.py').read_text(encoding='utf-8'))
    code = '\n\n'.join(parts)
    compile(code, 'retail_etl.py', 'exec')
    return code


if __name__ == '__main__':
    out = ROOT/'data/retail_etl.py'
    out.parent.mkdir(exist_ok=True)
    out.write_bytes(bundle().encode())
    print(out)
