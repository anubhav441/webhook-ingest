# Solution

## What was broken

I found three main issues while going through the code.

The first issue was with recording processing. The webhook handler started the recording work in a goroutine but passed the HTTP request context to it. Once the request was completed, that context could be cancelled, so the recording processing could fail before updating the database. Also, the error from the background task was not being logged.

I changed the background recording work to use a separate context and added error logging so failures are not silently ignored.

The second issue was that recording processing was only started when a webhook was received. If the application restarted while a recording was still being processed, that work was lost. I added a recovery step during application startup which looks for calls where `recording_processed` is still false and processes them.

The third part was making sure duplicate webhook deliveries are handled safely. The provider can send the same event more than once, including at the same time. The existing PostgreSQL-based idempotency uses the `event_id` as the unique key and performs the insert atomically, so only the first delivery is processed. The duplicate deliveries return successfully without updating the call statistics again.

I also added tests for concurrent duplicate deliveries, recording processing, and recovery of pending recordings.

## Why I used PostgreSQL for deduplication

I used PostgreSQL because it is already the durable source of truth for webhook events.

Using an atomic database insert with the unique `event_id` constraint means the check and insert happen safely even if multiple requests arrive at the same time. It also means the deduplication information survives application restarts.

Redis was another possible option since it is already available in the project, but using Redis for the source of truth would add another place where idempotency state needs to be managed. For this service, PostgreSQL keeps the design simpler and more reliable.

## What I would change for 10,000 webhooks/second

For much higher traffic, I would keep the webhook endpoint as lightweight as possible.

The API would validate the request, perform the idempotency check, persist the event, and then put the processing work into a durable queue. Separate workers could process recordings and other background tasks.

I would also look at database connection-pool sizing, batching where possible, horizontal scaling of the API, queue backpressure, and monitoring/metrics. Redis could be used more heavily as a cache, but I would still keep PostgreSQL as the durable source of truth for idempotency.