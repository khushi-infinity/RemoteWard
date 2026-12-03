import { SendMessageCommand } from '@aws-sdk/client-sqs';

/**
 * Publishes the file pointer to SQS. The API only waits for the broker ack,
 * which is why the request returns in milliseconds instead of waiting for
 * processing.
 */
export function createQueuePublisher({ sqs, queueUrl }) {
  return {
    async publish(job) {
      const response = await sqs.send(
        new SendMessageCommand({
          QueueUrl: queueUrl,
          MessageBody: JSON.stringify(job),
          MessageAttributes: {
            jobId: { DataType: 'String', StringValue: job.jobId },
            contentType: { DataType: 'String', StringValue: job.contentType ?? 'application/octet-stream' },
          },
        }),
      );
      return response.MessageId;
    },
  };
}
