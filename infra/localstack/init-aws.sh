#!/usr/bin/env bash
# Runs inside the LocalStack container once the emulator is ready.
# Creates the uploads bucket, the processing queue and its dead-letter queue.
set -euo pipefail

BUCKET="${S3_BUCKET:-remoteward-uploads}"
QUEUE="remoteward-processing"
DLQ="${QUEUE}-dlq"

echo "[init] creating bucket s3://${BUCKET}"
awslocal s3 mb "s3://${BUCKET}" 2>/dev/null || echo "[init] bucket already exists"

echo "[init] creating dead-letter queue ${DLQ}"
awslocal sqs create-queue --queue-name "${DLQ}" >/dev/null

DLQ_ARN="$(awslocal sqs get-queue-attributes \
  --queue-url "http://localhost:4566/000000000000/${DLQ}" \
  --attribute-names QueueArn \
  --query 'Attributes.QueueArn' \
  --output text)"

echo "[init] creating queue ${QUEUE} (visibility 60s, redrive after 3 receives -> ${DLQ})"
awslocal sqs create-queue \
  --queue-name "${QUEUE}" \
  --attributes "{\"VisibilityTimeout\":\"60\",\"MessageRetentionPeriod\":\"86400\",\"ReceiveMessageWaitTimeSeconds\":\"20\",\"RedrivePolicy\":\"{\\\"deadLetterTargetArn\\\":\\\"${DLQ_ARN}\\\",\\\"maxReceiveCount\\\":\\\"3\\\"}\"}" \
  >/dev/null

echo "[init] ready:"
awslocal s3 ls
awslocal sqs list-queues
