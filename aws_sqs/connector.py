"""This connector demonstrates how to sync data from a push-based source using Amazon SQS.
The source pushes messages to an SQS queue at any time, and each sync drains the messages that are waiting in the queue.
See the Technical Reference documentation (https://fivetran.com/docs/connector-sdk/technical-reference)
and the Best Practices documentation (https://fivetran.com/docs/connector-sdk#connectordevelopmentbestpractices) for details
"""

# For reading configuration from a JSON file
import json

# For measuring how long the sync has been draining the queue
import time

# For converting the SQS sent timestamp into a UTC datetime
from datetime import datetime, timezone

# Import required classes from fivetran_connector_sdk
from fivetran_connector_sdk import Connector

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For creating the Amazon SQS client
import boto3

# For configuring the automatic retries of the Amazon SQS client
from botocore.config import Config

# For handling the errors raised by the Amazon SQS client
from botocore.exceptions import BotoCoreError, ClientError

# Name of the destination table that stores the messages
__TABLE_NAME = "sqs_message"

# Maximum number of messages returned by one receive call. Amazon SQS allows at most 10.
__MAX_MESSAGES_PER_RECEIVE = 10

# Number of seconds a receive call waits for messages to arrive before returning an empty response.
# Waiting (long polling) makes an empty response a reliable signal that the queue is drained.
__WAIT_TIME_SECONDS = 5

# Number of seconds a received message stays hidden from other consumers.
# It must be longer than the time needed to upsert, checkpoint and delete one batch of messages.
__VISIBILITY_TIMEOUT_SECONDS = 300

# Maximum number of seconds one sync spends draining the queue.
# A queue that receives messages continuously is never empty, so the sync stops here and the next sync continues.
__MAX_SYNC_DURATION_SECONDS = 1800

# Maximum number of attempts the Amazon SQS client makes for one request, with exponential backoff between attempts
__MAX_ATTEMPTS = 5


def validate_configuration(configuration: dict):
    """
    Validate the configuration dictionary to ensure it contains all required parameters.
    This function is called at the start of the update method to ensure that the connector has all necessary configuration values.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Raises:
        ValueError: if any required configuration parameter is missing, blank, not a string or still a placeholder.
    """
    required_configs = ["aws_access_key_id", "aws_secret_access_key", "region", "queue_url"]
    for key in required_configs:
        value = configuration.get(key)
        # Reject missing, non-string and whitespace-only values before they reach the AWS client.
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Missing required configuration value: {key}")
        # Reject placeholders such as <YOUR_AWS_REGION> that were not replaced in configuration.json.
        if value.strip().startswith("<") and value.strip().endswith(">"):
            raise ValueError(
                f"Replace the placeholder value of the configuration parameter: {key}"
            )


def schema(configuration: dict):
    """
    Define the schema function which lets you configure the schema your connector delivers.
    See the technical reference documentation for more details on the schema function:
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#schema
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    """

    return [
        {
            "table": __TABLE_NAME,  # Name of the table in the destination, required.
            "primary_key": ["message_id"],  # Amazon SQS assigns a unique ID to every message.
            "columns": {  # Definition of columns and their types, optional.
                "message_id": "STRING",
                "body": "STRING",
                "message_attributes": "JSON",
                "sent_at": "UTC_DATETIME",
                "approximate_receive_count": "INT",
            },
        },
    ]


def create_sqs_client(configuration: dict):
    """
    Create the Amazon SQS client used to receive and delete messages.
    The client retries throttled requests and transient failures with exponential backoff.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        An Amazon SQS client.
    """
    return boto3.client(
        "sqs",
        aws_access_key_id=configuration["aws_access_key_id"],
        aws_secret_access_key=configuration["aws_secret_access_key"],
        region_name=configuration["region"],
        config=Config(retries={"max_attempts": __MAX_ATTEMPTS, "mode": "standard"}),
    )


def receive_messages(sqs_client, queue_url: str):
    """
    Receive one batch of messages from the queue.
    Received messages are hidden from other consumers for the visibility timeout, but they stay in the queue until they are deleted.
    Args:
        sqs_client: the Amazon SQS client.
        queue_url: the URL of the queue to receive messages from.
    Returns:
        A list of messages. The list is empty when no message arrived within the wait time.
    Raises:
        RuntimeError: if the messages cannot be received.
    """
    try:
        response = sqs_client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=__MAX_MESSAGES_PER_RECEIVE,
            WaitTimeSeconds=__WAIT_TIME_SECONDS,
            VisibilityTimeout=__VISIBILITY_TIMEOUT_SECONDS,
            MessageSystemAttributeNames=["SentTimestamp", "ApproximateReceiveCount"],
            MessageAttributeNames=["All"],
        )
    except (ClientError, BotoCoreError) as error:
        raise RuntimeError(f"Failed to receive messages from the queue: {error}") from error
    return response.get("Messages", [])


def build_record(message: dict):
    """
    Convert an Amazon SQS message into a record for the destination table.
    Modify this function to parse the message body into the columns your use case needs.
    Args:
        message: a message returned by the Amazon SQS receive call.
    Returns:
        A dictionary representing the record to be upserted.
    """
    system_attributes = message.get("Attributes", {})
    sent_timestamp_milliseconds = int(system_attributes["SentTimestamp"])
    sent_at = datetime.fromtimestamp(sent_timestamp_milliseconds / 1000, tz=timezone.utc)

    # Keep the message attributes that have a string value. This covers the String and Number data types.
    message_attributes = {
        name: attribute["StringValue"]
        for name, attribute in message.get("MessageAttributes", {}).items()
        if "StringValue" in attribute
    }

    return {
        "message_id": message["MessageId"],
        "body": message["Body"],
        "message_attributes": message_attributes,
        "sent_at": sent_at.isoformat(),
        "approximate_receive_count": int(system_attributes["ApproximateReceiveCount"]),
    }


def delete_messages(sqs_client, queue_url: str, messages: list):
    """
    Delete one batch of messages from the queue so that they are not delivered again.
    A message that fails to be deleted is delivered again after the visibility timeout.
    This is safe, because upserting the same message ID again overwrites the same row.
    Args:
        sqs_client: the Amazon SQS client.
        queue_url: the URL of the queue to delete messages from.
        messages: the messages to delete.
    Raises:
        RuntimeError: if the delete request fails.
    """
    entries = [
        {"Id": str(index), "ReceiptHandle": message["ReceiptHandle"]}
        for index, message in enumerate(messages)
    ]
    try:
        response = sqs_client.delete_message_batch(QueueUrl=queue_url, Entries=entries)
    except (ClientError, BotoCoreError) as error:
        raise RuntimeError(f"Failed to delete messages from the queue: {error}") from error

    failed_count = len(response.get("Failed", []))
    if failed_count:
        log.warning(f"{failed_count} message(s) were not deleted and will be delivered again")


def update(configuration: dict, state: dict):
    """
    Define the update function, which is a required function, and is called by Fivetran during each sync.
    See the technical reference documentation for more details on the update function
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#update
    Args:
        configuration: A dictionary containing connection details
        state: A dictionary containing state information from previous runs
        The state dictionary is empty for the first sync or for any full re-sync
    """
    log.warning("Example: Source Examples : AWS SQS")

    # Validate the configuration to ensure it contains all required values.
    validate_configuration(configuration=configuration)

    queue_url = configuration["queue_url"]
    sqs_client = create_sqs_client(configuration)

    synced_count = 0
    sync_deadline = time.monotonic() + __MAX_SYNC_DURATION_SECONDS

    # A push-based source has no cursor to resume from: the queue holds exactly the messages that are not synced yet.
    # Each iteration handles one small batch, so the connector never holds more than one batch in memory.
    while time.monotonic() < sync_deadline:
        messages = receive_messages(sqs_client, queue_url)

        # An empty response after long polling means the queue is drained, so the sync is complete.
        if not messages:
            break

        for message in messages:
            # The 'upsert' operation is used to insert or update data in the destination table.
            # The first argument is the name of the destination table.
            # The second argument is a dictionary containing the record to be upserted.
            op.upsert(table=__TABLE_NAME, data=build_record(message))

        # Save the progress by checkpointing the state. This tells Fivetran it is safe to write the batch to the destination.
        # The state is unchanged, because the queue itself tracks which messages are not synced yet.
        # Learn more about how and where to checkpoint by reading our best practices documentation
        # (https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets).
        op.checkpoint(state)

        # Delete the messages only after the checkpoint call returns. If the sync fails before this point,
        # the messages become visible again after the visibility timeout and the next sync picks them up.
        # Amazon SQS cannot replay a deleted message, so a batch that is not persisted after this point is not synced again.
        # See the "Additional considerations" section of the README for a stricter pattern.
        delete_messages(sqs_client, queue_url, messages)
        synced_count += len(messages)

    log.info(f"Synced {synced_count} message(s) from the queue")


# Create the connector object using the schema and update functions
connector = Connector(update=update, schema=schema)

# Check if the script is being run as the main module.
# This is Python's standard entry method allowing your script to be run directly from the command line or IDE 'run' button.
#
# IMPORTANT: The recommended way to test your connector is using the Fivetran debug command:
#   fivetran debug
#
# This local testing block is provided as a convenience for quick debugging during development,
# such as using IDE debug tools (breakpoints, step-through debugging, etc.).
# Note: This method is not called by Fivetran when executing your connector in production.
# Always test using 'fivetran debug' prior to finalizing and deploying your connector.
if __name__ == "__main__":
    # Open the configuration.json file and load its contents
    with open("configuration.json", "r") as f:
        configuration = json.load(f)

    # Test the connector locally
    connector.debug(configuration=configuration)
