"""Manual B002 workflow. Only start launches the paid Glue job."""
import argparse
from .incremental_etl import Increment, ARN, RAW, VALID, validated_bytes, fetch, r, require

COUNTS = dict(customer_visit=5063, event=720, sales=3541, sales_detail=10549, weather_store=21900)
job = Increment('B002',COUNTS)
SHA, NAME, EXEC = job.sha, job.name, job.execution
payload, verify = job.payload, job.verify


check_ledger = r.check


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
