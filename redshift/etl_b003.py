"""Manual B003 workflow. Only start launches the paid Glue job."""
import argparse
from .incremental_etl import Increment, ARN, RAW, VALID, validated_bytes, fetch, r, require

COUNTS = dict(customer_visit=5176, event=720, sales=3593, sales_detail=10799, weather_store=21960)
job = Increment('B003',COUNTS)
SHA, NAME, EXEC = job.sha, job.name, job.execution
payload, verify = job.payload, job.verify


def check_ledger(row):
    from .reconcile_b002 import reconciled
    require(reconciled(row), 'Expected B001 and B002 committed')


def preview(session):
    return job.preview(session,check_ledger)


def run(session,action):
    return job.run(session,action,preview)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=['preview','start','status'])
    args=parser.parse_args()
    import boto3
    run(boto3.Session(region_name=r.REGION),args.action)
