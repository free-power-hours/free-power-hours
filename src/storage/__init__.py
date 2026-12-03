"""Storage Layer: MongoDB collections fed from Kafka by one Spark streaming job.

* `mongo.py`          - connection, collection names, indexes, `read_collection()` for Spark
* `kafka_to_mongo.py` - Spark Structured Streaming job Kafka -> MongoDB (upsert / append)
"""
