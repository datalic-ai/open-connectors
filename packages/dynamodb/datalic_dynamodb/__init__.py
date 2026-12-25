"""
Datalic DynamoDB — Amazon DynamoDB connector.


"""
__version__ = "0.1.0"
from datalic_dynamodb.connector import DynamoDBConnector
from datalic_dynamodb.capabilities import CAPABILITIES
__all__ = ["DynamoDBConnector", "CAPABILITIES"]
