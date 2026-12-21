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
- At-least-once delivery – Never deletes a message in the sync that reads it. A later sync deletes the message only after Fivetran saved the checkpoint that covers it, so a failed sync does not lose messages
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
2. Deletes the messages that an earlier sync already saved, and upserts the new ones.
3. Repeats until a request returns no messages, which means no message is left to read.

The connector checkpoints after every 1,000 processed messages and at the end of the sync.

A queue that receives messages continuously is never empty. To keep each sync bounded, the connector also stops after 30 minutes, and the next sync continues with the remaining messages. You can change this limit with the `__MAX_SYNC_DURATION_SECONDS` constant.

## Data handling

Amazon SQS cannot return a message after it is deleted, and a checkpoint call that returns does not prove that Fivetran saved the data. For this reason, the connector deletes a message in two phases that span two syncs:

1. Message retrieval – `receive_messages()` receives a batch. Amazon SQS hides the batch from other consumers for the visibility timeout (35 minutes), but keeps it in the queue.
2. Record mapping – `build_record()` converts each new message into a row. Modify this function to parse the message body into the columns your use case needs.
3. Data upsert – `update()` upserts each row into the `SQS_MESSAGE` table and records the message ID in the state. It does not delete the message.
4. Checkpointing – `update()` checkpoints the state, which holds the IDs of the synced messages that are still in the queue.
5. Message deletion – When the visibility timeout expires, a later sync receives the same messages again. `update()` finds their IDs in the state that Fivetran passed to it and `delete_messages()` deletes them. Fivetran only passes a state that it saved, so these messages are known to be in the destination.

If a sync fails, or its checkpoint is not saved, the next sync does not find the message IDs in its state. It upserts the messages again, and the message ID is the primary key, so they overwrite the same rows instead of creating duplicates.

The state has the following format. Each value is the time, in epoch seconds, when the message was synced:

```json
{
  "pending_delete_message_ids": {
    "5fea7756-0ea4-451a-a703-a558b933e274": 1766300000
  }
}
```

The connector keeps the state small in two ways:

- It stops reading new messages when 10,000 synced messages wait for deletion (`__MAX_PENDING_DELETE_MESSAGES`). The remaining messages stay in the queue for a later sync.
- `load_pending_deletes()` drops the IDs that are older than 14 days, the longest time Amazon SQS keeps a message.

## Error handling

- Configuration validation – `validate_configuration()` raises a `ValueError` when a required configuration parameter is missing, blank, not a string, or still a placeholder
- Transient failures – The Amazon SQS client created in `create_sqs_client()` retries throttled requests and transient failures up to 5 times with exponential backoff
- Request failures – `receive_messages()` and `delete_messages()` catch the client errors that remain after the retries and re-raise them as a `RuntimeError` with a contextual message
- Partial delete failures – `delete_messages()` logs a warning when some messages of a batch are not deleted. Their IDs stay in the state, so a later sync deletes them when they are delivered again

## Tables created

The connector creates a single table to store the messages:

### `SQS_MESSAGE`

| Column | Type | Description |
|--------|------|-------------|
| `message_id` | STRING | Unique ID that Amazon SQS assigns to the message. Primary key |
| `body` | STRING | Body of the message as sent by the source |
| `message_attributes` | JSON | Message attributes that have a string value (the `String` and `Number` data types) |
| `sent_at` | UTC_DATETIME | Time the message was sent to the queue |
| `approximate_receive_count` | INT | Number of times the message was received from the queue when it was synced |

## Additional considerations

- Message retention – Amazon SQS deletes messages that stay in the queue longer than the retention period of the queue (4 days by default, 14 days at most). Schedule the connector to sync more often than the retention period, otherwise messages are lost.
- Dead-letter queues – The connector receives every message at least twice: once to sync it and once to delete it. If the queue has a dead-letter queue, a message that is received more times than the `maxReceiveCount` of the queue moves to the dead-letter queue. Set `maxReceiveCount` to 3 or more to allow for failed syncs. A value of 1 moves every synced message to the dead-letter queue.
- Deletion delay – A synced message stays in the queue, hidden, until the first sync that starts after its visibility timeout (35 minutes) expires. Queue metrics count these messages as in flight. Amazon SQS allows about 120,000 in-flight messages per standard queue.
- Queue type – The connector is designed for standard queues. In a FIFO queue, a message that waits for deletion blocks the later messages of its message group until it is deleted.
- Single consumer – A message deleted by one consumer is not available to others. Use a queue that is dedicated to this connector. To deliver the same events to several consumers, publish them to an Amazon SNS topic and subscribe one queue per consumer.

The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.
