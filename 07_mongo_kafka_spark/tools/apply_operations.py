"""The application: applies the operations of data/operations.jsonl to MongoDB, in the order of the file.

You do not change this script. It plays the part of the inspection application that writes to the database.

Usage:
    python apply_operations.py --uri "mongodb://mongo:27017/?replicaSet=rs0" --file data/operations.jsonl --rate 100

--rate is the number of operations per second. Needs the pymongo package.
"""
import argparse
import time

from bson import json_util
from pymongo import MongoClient

parser = argparse.ArgumentParser()
parser.add_argument("--uri", default="mongodb://mongo:27017/?replicaSet=rs0")
parser.add_argument("--db", default="city")
parser.add_argument("--collection", default="inspections")
parser.add_argument("--file", default="data/operations.jsonl")
parser.add_argument("--rate", type=float, default=100, help="operations per second")
args = parser.parse_args()

collection = MongoClient(args.uri)[args.db][args.collection]
counts = {"insert": 0, "update": 0, "delete": 0}
started = time.time()
with open(args.file, encoding="utf-8") as f:
    for number, line in enumerate(f, start=1):
        operation = json_util.loads(line)
        if operation["op"] == "insert":
            collection.insert_one(operation["doc"])
        elif operation["op"] == "update":
            collection.update_one({"_id": operation["_id"]}, {"$set": operation["set"]})
        elif operation["op"] == "delete":
            collection.delete_one({"_id": operation["_id"]})
        counts[operation["op"]] += 1
        if number % 1000 == 0:
            print(f"{number} operations applied {counts}", flush=True)
        # keep the wanted speed
        ahead = number / args.rate - (time.time() - started)
        if ahead > 0:
            time.sleep(ahead)
print(f"finished: {sum(counts.values())} operations {counts}, "
      f"documents in the collection: {collection.count_documents({})}")
