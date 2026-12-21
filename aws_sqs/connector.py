"""This connector demonstrates how to sync data from a push-based source using Amazon SQS.
The source pushes messages to an SQS queue at any time, and each sync drains the messages that are waiting in the queue.
A message is deleted from the queue only by the next sync, after Fivetran saved the checkpoint of the sync that read it.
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

# Maximum number of seconds one sync spends draining the queue.
# A queue that receives messages continuously is never empty, so the sync stops here and the next sync continues.
__MAX_SYNC_DURATION_SECONDS = 1800

# Number of seconds a received message stays hidden from other consumers.
# A synced message stays in the queue until the next sync deletes it with the receipt handle saved in the state.
# Amazon SQS only accepts the most recent receipt handle of a message, so the message must not be received again
# before that. This is why the visibility timeout is longer than the maximum sync duration.
__VISIBILITY_TIMEOUT_SECONDS = __MAX_SYNC_DURATION_SECONDS + 300

# Key of the state entry that holds the synced messages that are still in the queue.
# It maps each message ID to the receipt handle that deletes the message and to the time the message was synced.
__PENDING_DELETE_STATE_KEY = "pending_delete_messages"

# Maximum number of synced messages that can wait for deletion. It bounds the size of the state,
# because a receipt handle can be up to 1,024 characters long.
# When the limit is reached, the sync stops reading new messages and the next sync continues.
__MAX_PENDING_DELETE_MESSAGES = 5000

# Maximum number of messages deleted by one delete call. Amazon SQS allows at most 10.
__MAX_MESSAGES_PER_DELETE = 10

# Number of seconds after which a synced message is dropped from the state.
# Amazon SQS keeps a message for at most 14 days, so an older entry belongs to a message that is no longer in the queue.
__PENDING_DELETE_RETENTION_SECONDS = 14 * 24 * 60 * 60

# Number of processed messages after which the sync checkpoints the state
__CHECKPOINT_INTERVAL_MESSAGES = 1000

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


def receive_messages(sqs_client, queue_url: str, max_messages: int):
    """
    Receive one batch of messages from the queue.
    Received messages are hidden from other consumers for the visibility timeout, but they stay in the queue until they are deleted.
    Args:
        sqs_client: the Amazon SQS client.
        queue_url: the URL of the queue to receive messages from.
        max_messages: the maximum number of messages to receive.
    Returns:
        A list of messages. The list is empty when no message arrived within the wait time.
    Raises:
        RuntimeError: if the messages cannot be received.
    """
    try:
        response = sqs_client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=max_messages,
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


def delete_messages(sqs_client, queue_url: str, receipt_handles: dict):
    """
    Delete messages from the queue so that they are not delivered again.
    A message that fails to be deleted stays in the state, and the connector deletes it when it is delivered again.
    Args:
        sqs_client: the Amazon SQS client.
        queue_url: the URL of the queue to delete messages from.
        receipt_handles: a dictionary that maps the ID of each message to delete to its receipt handle.
    Returns:
        A list with the IDs of the messages that Amazon SQS reported as deleted.
    Raises:
        RuntimeError: if a delete request fails.
    """
    message_ids = list(receipt_handles)
    deleted_ids = []
    failed_count = 0

    # Amazon SQS deletes at most 10 messages per request, so the messages are deleted in small batches.
    for batch_start in range(0, len(message_ids), __MAX_MESSAGES_PER_DELETE):
        batch_ids = message_ids[batch_start : batch_start + __MAX_MESSAGES_PER_DELETE]
        # The Id of each entry is the position of its message in the batch.
        entries = [
            {"Id": str(index), "ReceiptHandle": receipt_handles[message_id]}
            for index, message_id in enumerate(batch_ids)
        ]
        try:
            response = sqs_client.delete_message_batch(QueueUrl=queue_url, Entries=entries)
        except (ClientError, BotoCoreError) as error:
            raise RuntimeError(f"Failed to delete messages from the queue: {error}") from error

        deleted_ids.extend(batch_ids[int(entry["Id"])] for entry in response.get("Successful", []))
        failed_count += len(response.get("Failed", []))

    if failed_count:
        log.warning(f"{failed_count} message(s) were not deleted and will be delivered again")
    return deleted_ids


def load_pending_deletes(state: dict):
    """
    Read the messages that the previous sync synced but did not delete.
    Fivetran only passes a state that it saved, so every message in it reached the destination.
    Args:
        state: a dictionary containing state information from previous runs.
    Returns:
        A dictionary that maps each message ID to a dictionary with the receipt handle of the message
        and the time, in epoch seconds, when the message was synced.
    """
    oldest_allowed = int(time.time()) - __PENDING_DELETE_RETENTION_SECONDS
    saved = state.get(__PENDING_DELETE_STATE_KEY, {})

    # Drop the messages that Amazon SQS no longer keeps, so that the state does not grow without bound.
    pending_deletes = {
        message_id: entry
        for message_id, entry in saved.items()
        if entry["synced_at"] > oldest_allowed
    }
    expired_count = len(saved) - len(pending_deletes)
    if expired_count:
        log.warning(f"Dropped {expired_count} expired message(s) from the state")
    return pending_deletes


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

    # Amazon SQS cannot return a deleted message, and a checkpoint call that returns does not prove that
    # Fivetran saved the batch. So the connector never deletes a message in the sync that upserts it.
    # It saves the message ID and receipt handle in the state and leaves the message in the queue.
    # The next sync finds them in the state that Fivetran passes to it, and only then deletes the message.
    pending_deletes = load_pending_deletes(state)

    # IDs that were in the saved state when this sync started. Only these messages are safe to delete.
    confirmed_ids = set(pending_deletes)

    synced_count = 0
    deleted_count = 0

    if pending_deletes:
        saved_receipt_handles = {
            message_id: entry["receipt_handle"] for message_id, entry in pending_deletes.items()
        }
        for message_id in delete_messages(sqs_client, queue_url, saved_receipt_handles):
            del pending_deletes[message_id]
            deleted_count += 1

        # Save the progress by checkpointing the state, so that the deleted messages leave the state.
        op.checkpoint({__PENDING_DELETE_STATE_KEY: pending_deletes})

    processed_since_checkpoint = 0
    sync_deadline = time.monotonic() + __MAX_SYNC_DURATION_SECONDS

    # Each iteration handles one small batch, so the connector never holds more than one batch of messages in memory.
    while time.monotonic() < sync_deadline:
        # A received message is hidden for the visibility timeout, so the sync never receives a message it cannot upsert.
        remaining_capacity = __MAX_PENDING_DELETE_MESSAGES - len(pending_deletes)
        if remaining_capacity <= 0:
            log.info("Too many synced messages wait for deletion. The next sync continues")
            break

        messages = receive_messages(
            sqs_client, queue_url, min(__MAX_MESSAGES_PER_RECEIVE, remaining_capacity)
        )

        # An empty response after long polling means no message is visible, so the sync is complete.
        if not messages:
            break

        redelivered_receipt_handles = {}
        upserted_in_batch = 0
        for message in messages:
            message_id = message["MessageId"]

            if message_id in confirmed_ids:
                # An earlier sync upserted this message and its checkpoint was saved, but the message is still in
                # the queue because its saved receipt handle was no longer the most recent one. Delete it with the new one.
                redelivered_receipt_handles[message_id] = message["ReceiptHandle"]
            elif message_id in pending_deletes:
                # This sync already upserted the message and its checkpoint is not confirmed yet. Leave it in the queue.
                continue
            else:
                # The 'upsert' operation is used to insert or update data in the destination table.
                # The first argument is the name of the destination table.
                # The second argument is a dictionary containing the record to be upserted.
                op.upsert(table=__TABLE_NAME, data=build_record(message))
                pending_deletes[message_id] = {
                    "receipt_handle": message["ReceiptHandle"],
                    "synced_at": int(time.time()),
                }
                upserted_in_batch += 1

        deleted_in_batch = 0
        if redelivered_receipt_handles:
            for message_id in delete_messages(sqs_client, queue_url, redelivered_receipt_handles):
                confirmed_ids.discard(message_id)
                deleted_in_batch += 1
                # Count the message only once if its saved receipt handle was already reported as deleted.
                if pending_deletes.pop(message_id, None):
                    deleted_count += 1

        # A batch with nothing to upsert and nothing to delete only holds messages that this sync already upserted.
        if not upserted_in_batch and not deleted_in_batch:
            log.info("The remaining messages wait for a later sync")
            break

        synced_count += upserted_in_batch
        processed_since_checkpoint += upserted_in_batch + deleted_in_batch

        if processed_since_checkpoint >= __CHECKPOINT_INTERVAL_MESSAGES:
            # Save the progress by checkpointing the state. This tells Fivetran it is safe to write the data to the destination.
            # The state holds the synced messages that are still in the queue.
            # Learn more about how and where to checkpoint by reading our best practices documentation
            # (https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets).
            op.checkpoint({__PENDING_DELETE_STATE_KEY: pending_deletes})
            processed_since_checkpoint = 0

    # Save the progress by checkpointing the state. This tells Fivetran it is safe to write the data to the destination.
    # The messages upserted in this sync are deleted by the next sync, once this state is passed back to the connector.
    # Learn more about how and where to checkpoint by reading our best practices documentation
    # (https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets).
    op.checkpoint({__PENDING_DELETE_STATE_KEY: pending_deletes})

    log.info(
        f"Synced {synced_count} message(s) and deleted {deleted_count} message(s) that the previous sync saved"
    )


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
