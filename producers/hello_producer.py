"""Phase 1 hello-world producer: sends a few test messages to the hello.world topic.

Run from the project root:  python -m producers.hello_producer
"""

import json
import uuid
from datetime import datetime, timezone

from common.kafka_utils import make_producer

TOPIC = "hello.world"
NUMBER_OF_MESSAGES = 5


def build_hello_message(number):
    """Build one test message as a Python dictionary."""
    return {
        # A unique id, so the consumer can recognize the same message if it sees it twice
        "message_id": str(uuid.uuid4()),
        "text": f"Hello from the producer, message {number}",
        # Always store times in UTC with a timezone, so there is no confusion later
        "sent_at": datetime.now(timezone.utc).isoformat(),
    }


def report_delivery(error, message):
    """Called by the Kafka library once the broker confirms (or rejects) a message."""
    if error is not None:
        print(f"FAILED to deliver message: {error}")
    else:
        print(
            f"Delivered to topic {message.topic()}, "
            f"partition {message.partition()}, offset {message.offset()}"
        )


def main():
    producer = make_producer(client_id="hello-producer")

    for number in range(1, NUMBER_OF_MESSAGES + 1):
        message = build_hello_message(number)
        producer.produce(
            topic=TOPIC,
            # The key decides which partition a message goes to.
            # Messages with the same key always land in the same partition.
            key=message["message_id"],
            # Kafka stores bytes, so we turn the dictionary into JSON text
            value=json.dumps(message),
            on_delivery=report_delivery,
        )

    # produce() only queues messages in memory. flush() waits until every
    # queued message has actually reached the broker (and runs the callbacks).
    remaining = producer.flush(timeout=10)
    if remaining > 0:
        print(f"{remaining} messages were NOT delivered. Is Redpanda running?")
    else:
        print(f"All {NUMBER_OF_MESSAGES} messages sent to {TOPIC}.")


if __name__ == "__main__":
    main()
