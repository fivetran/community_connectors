---
name: AWS SQS
description: Sync messages from a push-based source through an Amazon SQS queue
category: Message Queues & Streaming
---

# AWS SQS Connector Example

## Connector overview

This connector demonstrates how to sync data from a push-based source using the Fivetran Connector SDK. A push-based source sends events when they happen instead of exposing an API that can be queried later. Connector SDK connectors run on a schedule, so they cannot receive pushed events directly.

The solution is to put a queue between the source and the connector. The source pushes messages to an [Amazon SQS](https://aws.amazon.com/sqs/) queue at any time, the queue stores them, and each sync drains the messages that are waiting in the queue and delivers them to your destination.

You can use the same pattern for any source that can publish to Amazon SQS, for example, webhooks received through Amazon API Gateway, Amazon SNS topics, Amazon S3 event notifications, or your own applications.

## Requirements

- [Supported Python versions](https://github.com/fivetran/community_connectors/blob/main/README.md#requirements)
- Operating system:
  - Windows: 10 or later (64-bit only)
  - macOS: 13 (Ventura) or later (Apple Silicon [arm64] or Intel [x86_64])
  - Linux: Distributions such as Ubuntu 20.04 or later, Debian 10 or later, or Amazon Linux 2 or later (arm64 or x86_64)

## Getting started

Refer to the [Connector SDK Setup Guide](https://fivetran.com/docs/connector-sdk/getting-started) to get started.

To initialize a new Connector SDK project using this connector as a starting point, run:

```
fivetran init --template aws_sqs
```

`fivetran init` initializes a new Connector SDK project by setting up the project structure, configuration files, and a connector you can run immediately with `fivetran debug`. For more information on `fivetran init`, refer to the [Connector SDK `init` documentation](https://fivetran.com/docs/connector-sdk/getting-started/connector-sdk-commands#fivetraninit).

> Note: Ensure you have updated the `configuration.json` file with the necessary parameters before running `fivetran debug`. See the [Configuration file](#configuration-file) section for details on the required configuration parameters.

## Features

- Push-based source support – Uses an Amazon SQS queue as a buffer between a source that pushes events and a connector that syncs on a schedule
- Batch message processing – Receives messages in batches of up to 10 and never holds more than one batch in memory
- At-least-once delivery – Deletes messages from the queue only after the checkpoint call for their batch returns, so a sync that fails before that point does not lose messages
- Idempotent writes – Uses the Amazon SQS message ID as the primary key, so a message that is delivered again overwrites the same row
- Bounded sync duration – Stops when the queue is drained or after 30 minutes, whichever comes first

## Configuration file

The connector requires the following configuration parameters:

```json
{
  "aws_access_key_id": "<YOUR_AWS_ACCESS_KEY_ID>",
  "aws_secret_access_key": "<YOUR_AWS_SECRET_ACCESS_KEY>",
  "region": "<YOUR_AWS_REGION>",
  "queue_url": "<YOUR_SQS_QUEUE_URL>"
}
```

- `aws_access_key_id` – Access key ID of the IAM user the connector uses to read the queue
- `aws_secret_access_key` – Secret access key of the IAM user
- `region` – AWS region of the queue, for example, `us-east-1`
- `queue_url` – URL of the queue, for example, `https://sqs.us-east-1.amazonaws.com/123456789012/my-queue`

> Note: When submitting connector code as a community connector in the open-source [Community Connector repository](https://github.com/fivetran/community_connectors/tree/main), ensure the `configuration.json` file has placeholder values. When adding the connector to your production repository, ensure that the `configuration.json` file is not checked into version control to protect sensitive information.

## Requirements file

The `pyproject.toml` file specifies the Python libraries required by the connector:

```toml
dependencies = [
  "boto3==1.40.59",
]
```

> Note: [Some packages](https://fivetran.com/docs/connector-sdk/technical-reference#preinstalledpackages) are pre-installed in the Connector SDK runtime environment. To avoid dependency conflicts, do not declare them in `requirements.txt` or `pyproject.toml`.

## Authentication

The connector authenticates to AWS with the access key of an IAM user. To obtain the credentials:

1. Open the [IAM console](https://console.aws.amazon.com/iam/).

2. Create an IAM user, or select an existing one.

3. Attach a policy that allows the `sqs:ReceiveMessage` and `sqs:DeleteMessage` actions on your queue.

4. On the **Security credentials** tab, click **Create access key**.

5. Copy the access key ID and the secret access key to the `configuration.json` file.

## Pagination

Amazon SQS returns at most 10 messages per request, so the connector drains the queue in a loop (see `update()` and `receive_messages()`):

1. Receives a batch of up to 10 messages, waiting up to 5 seconds for messages to arrive.
2. Upserts the messages, checkpoints, and deletes them from the queue.
3. Repeats until a request returns no messages, which means the queue is drained.

A queue that receives messages continuously is never empty. To keep each sync bounded, the connector also stops after 30 minutes, and the next sync continues with the remaining messages. You can change this limit with the `__MAX_SYNC_DURATION_SECONDS` constant.

## Data handling

The queue itself tracks which messages are not synced yet, so the connector does not store a cursor in the state. The order of operations for each batch keeps the messages in the queue until the batch is checkpointed:

1. Message retrieval – `receive_messages()` receives a batch. Amazon SQS hides the batch from other consumers for the visibility timeout (5 minutes), but keeps it in the queue.
2. Record mapping – `build_record()` converts each message into a row. Modify this function to parse the message body into the columns your use case needs.
3. Data upsert – `update()` upserts each row into the `SQS_MESSAGE` table.
4. Checkpointing – `update()` checkpoints after every batch.
5. Message deletion – `delete_messages()` deletes the batch from the queue only after the checkpoint call returns.

If a sync fails before the messages are deleted, they become visible again after the visibility timeout and the next sync picks them up. This means a message can be delivered more than once. The message ID is the primary key, so a repeated message overwrites the same row instead of creating a duplicate.

## Error handling

- Configuration validation – `validate_configuration()` raises a `ValueError` when a required configuration parameter is missing
- Transient failures – The Amazon SQS client created in `create_sqs_client()` retries throttled requests and transient failures up to 5 times with exponential backoff
- Request failures – `receive_messages()` and `delete_messages()` catch the client errors that remain after the retries and re-raise them as a `RuntimeError` with a contextual message
- Partial delete failures – `delete_messages()` logs a warning when some messages of a batch are not deleted. These messages are delivered again and overwrite the same rows

## Tables created

The connector creates a single table to store the messages:

### `SQS_MESSAGE`

| Column | Type | Description |
|--------|------|-------------|
| `message_id` | STRING | Unique ID that Amazon SQS assigns to the message. Primary key |
| `body` | STRING | Body of the message as sent by the source |
| `message_attributes` | JSON | Message attributes that have a string value (the `String` and `Number` data types) |
| `sent_at` | UTC_DATETIME | Time the message was sent to the queue |
| `approximate_receive_count` | INT | Number of times the message was received from the queue |

## Additional considerations

- Message retention – Amazon SQS deletes messages that stay in the queue longer than the retention period of the queue (4 days by default, 14 days at most). Schedule the connector to sync more often than the retention period, otherwise messages are lost.
- Dead-letter queues – If the queue has a dead-letter queue, a message that is received more times than the `maxReceiveCount` of the queue moves to the dead-letter queue. Set `maxReceiveCount` high enough to allow for failed syncs.
- Deletion is not replayable – Amazon SQS cannot return a message after it is deleted. The connector deletes a batch as soon as the checkpoint call for that batch returns, and it has no later confirmation that the batch reached the destination. If the batch is not persisted after that point, its messages are not synced again. If your use case cannot tolerate this, record the IDs of the synced messages in the state and delete those messages in the next sync, which only receives a state that was saved.
- Single consumer – A message deleted by one consumer is not available to others. Use a queue that is dedicated to this connector. To deliver the same events to several consumers, publish them to an Amazon SNS topic and subscribe one queue per consumer.

The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.
