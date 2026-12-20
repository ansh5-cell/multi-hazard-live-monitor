"""Phase 1 hello-world consumer: reads hello.world messages and saves them to Postgres.

Run from the project root:  python -m processor.hello_consumer
Stop it with Ctrl + C.
"""

import json
import signal

import psycopg

from common.config import postgres_connection_string
from common.kafka_utils import make_consumer

TOPIC = "hello.world"
GROUP_ID = "hello-consumer"

# ON CONFLICT DO NOTHING: if this message_id is already in the table, skip it.
# That makes saving the same message twice harmless ("idempotent").
INSERT_SQL = """
    INSERT INTO hello_messages (message_id, text, sent_at, kafka_partition, kafka_offset)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (message_id) DO NOTHING
"""


def save_message(connection, payload, partition, offset):
    """Insert one message into Postgres. Returns True if it was new, False if a duplicate."""
    with connection.cursor() as cursor:
        cursor.execute(
            INSERT_SQL,
            (payload["message_id"], payload["text"], payload["sent_at"], partition, offset),
        )
        # rowcount is 1 when a row was inserted and 0 when ON CONFLICT skipped it
        was_new = cursor.rowcount == 1
    connection.commit()
    return was_new


def treat_sigterm_like_ctrl_c(signal_number, frame):
    """Docker stops containers with a SIGTERM signal instead of Ctrl + C.

    Turning it into KeyboardInterrupt means both ways of stopping go through
    the same clean shutdown code in main().
    """
    raise KeyboardInterrupt


def main():
    signal.signal(signal.SIGTERM, treat_sigterm_like_ctrl_c)
    consumer = make_consumer(group_id=GROUP_ID, topics=[TOPIC])
    connection = psycopg.connect(postgres_connection_string())
    print(f"Listening on {TOPIC} as group {GROUP_ID}. Press Ctrl + C to stop.")

    try:
        while True:
            # Wait up to 1 second for the next message
            message = consumer.poll(timeout=1.0)
            if message is None:
                continue  # nothing new yet, keep waiting
            if message.error():
                print(f"Kafka error: {message.error()}")
                continue

            payload = json.loads(message.value())
            was_new = save_message(connection, payload, message.partition(), message.offset())
            status = "saved" if was_new else "duplicate, skipped"
            print(
                f"partition {message.partition()} offset {message.offset()}: "
                f"{payload['text']} ({status})"
            )

            # Only now, after the row is safely in Postgres, move our bookmark
            # forward. If we crash before this line, we re-read the message on
            # restart, and ON CONFLICT makes that re-read harmless.
            consumer.commit(message=message, asynchronous=False)
    except KeyboardInterrupt:
        print("Stopping.")
    finally:
        # close() tells the group we left, so partitions get reassigned quickly
        consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
