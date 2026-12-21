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
- At-least-once delivery – Never deletes a message in the sync that reads it. The next sync deletes the message only after Fivetran saved the checkpoint that covers it, so a failed sync does not lose messages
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
- `region` – AWS region of the queue, for example, `us-east-1`. It must match the region in the `queue_url`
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

1. Deletes the messages that the previous sync saved, in batches of up to 10.
2. Receives a batch of up to 10 new messages, waiting up to 5 seconds for messages to arrive.
3. Upserts the batch.
4. Repeats steps 2 and 3 until a request returns no messages, which means no message is left to read.

The connector checkpoints after every 1,000 processed messages and at the end of the sync.

A queue that receives messages continuously is never empty. To keep each sync bounded, the connector also stops after 30 minutes, and the next sync continues with the remaining messages. You can change this limit with the `__MAX_SYNC_DURATION_SECONDS` constant.

## Data handling

Amazon SQS cannot return a message after it is deleted, and a checkpoint call that returns does not prove that Fivetran saved the data. For this reason, the connector deletes a message in two phases that span two syncs:

1. Message retrieval – `receive_messages()` receives a batch. Amazon SQS hides the batch from other consumers for the visibility timeout (35 minutes), but keeps it in the queue.
2. Record mapping – `build_record()` converts each message into a row. Modify this function to parse the message body into the columns your use case needs.
3. Data upsert – `update()` upserts each row into the `SQS_MESSAGE` table. It saves the message ID and the receipt handle of the message in the state. It does not delete the message.
4. Checkpointing – `update()` checkpoints the state, which holds the messages that the sync upserted.
5. Message deletion – The next sync starts with the state that Fivetran passed to it. Fivetran only passes a state that it saved, so the messages in it are known to be in the destination. `delete_messages()` deletes them with the saved receipt handles before the sync reads new messages, and the sync then removes them from the state.

If a sync fails, or its checkpoint is not saved, the next sync does not find the messages in its state. It does not delete them. Amazon SQS delivers them again when the visibility timeout expires, and the connector upserts them again. The message ID is the primary key, so they overwrite the same rows instead of creating duplicates.

Amazon SQS only accepts the most recent receipt handle of a message. If a message is received again before the next sync, for example, by another consumer, the saved receipt handle no longer deletes it. If the connector receives the message again in the sync that tried to delete it, it recognizes the ID and deletes the message with the new receipt handle instead of upserting it. If the message is delivered again in a later sync, the connector upserts it onto the same row, and the sync after that deletes it.

The state maps the ID of each message to its receipt handle:

```json
{
  "pending_delete_messages": {
    "5fea7756-0ea4-451a-a703-a558b933e274": "AQEBwJnKyrHigUMZj6rYigCgxlaS3SLy0a..."
  }
}
```

The connector keeps the state small in two ways:

- The state only holds the messages of the most recent sync. Each sync makes one attempt to delete the messages that the previous sync saved and then removes all of them from the state, including a message that was not deleted. A message that is no longer in the queue therefore cannot stay in the state.
- A sync stops reading new messages after it upserted 5,000 messages (`__MAX_PENDING_DELETE_MESSAGES`). The remaining messages stay in the queue, visible, and the next sync continues with them.

## Error handling

- Configuration validation – `validate_configuration()` raises a `ValueError` when a required configuration parameter is missing, blank, not a string, or still a placeholder, and when the `region` differs from the region in a standard `queue_url`
- Transient failures – The Amazon SQS client created in `create_sqs_client()` retries throttled requests and transient failures up to 5 times with exponential backoff
- Request failures – `receive_messages()` and `delete_messages()` catch the client errors that remain after the retries and re-raise them as a `RuntimeError` with a contextual message
- Partial delete failures – `delete_messages()` logs a warning when some messages of a batch are not deleted. Amazon SQS delivers them again after their visibility timeout. The connector then deletes them, or upserts them onto the same rows and deletes them in the following sync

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
- Dead-letter queues – The connector normally receives a message once, and receives it again after a failed sync. If the queue has a dead-letter queue, a message that is received more times than the `maxReceiveCount` of the queue moves to the dead-letter queue. Set `maxReceiveCount` to 3 or more to allow for failed syncs.
- Deletion delay – A synced message stays in the queue until the next sync deletes it. It is hidden for the visibility timeout (35 minutes), and queue metrics count it as in flight during that time. If the next sync starts later than that, the message is visible again for a short time, and the sync deletes it instead of syncing it again.
- Failed syncs – The messages that a failed sync received stay hidden until their visibility timeout (35 minutes) expires. A later sync delivers them.
- Queue type – The connector is designed for standard queues. In a FIFO queue, a message that waits for deletion blocks the later messages of its message group until it is deleted, and its receipt handle stops working when the visibility timeout expires.
- Single consumer – A message deleted by one consumer is not available to others, and a message received by another consumer invalidates the receipt handle that the connector saved. Use a queue that is dedicated to this connector. To deliver the same events to several consumers, publish them to an Amazon SNS topic and subscribe one queue per consumer.

The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.
