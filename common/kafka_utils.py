"""Creates Kafka producers and consumers with the same safe settings everywhere.

Putting these settings in one place means every poller and processor behaves
the same way, and we only have to explain (and fix) them once.
"""

from confluent_kafka import Consumer, Producer

from common.config import KAFKA_BOOTSTRAP_SERVERS


def make_producer(client_id):
    """Return a producer that will not lose or duplicate messages on retries."""
    settings = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        # A name that shows up in broker logs, handy for debugging
        "client.id": client_id,
        # Wait until the broker has safely stored the message before
        # calling it "delivered" (acks=all is the safest choice).
        "acks": "all",
        # If a send is retried after a network hiccup, the broker recognizes
        # the duplicate and stores the message only once.
        "enable.idempotence": True,
    }
    return Producer(settings)


def make_consumer(group_id, topics):
    """Return a consumer subscribed to topics, where WE decide when offsets are committed."""
    settings = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        # Consumers with the same group.id share the work and share one
        # bookmark ("committed offset") per partition.
        "group.id": group_id,
        # If this group has never committed a bookmark, start from the
        # oldest message instead of only new ones.
        "auto.offset.reset": "earliest",
        # Do not move the bookmark automatically. We commit only after a
        # message is fully processed, so a crash never skips a message.
        "enable.auto.commit": False,
        # If a consumer dies without saying goodbye (kill -9, power loss), the
        # broker only notices when its heartbeats stop for this long. Until
        # then, its partitions are not handed to anyone, so nothing is read.
        # The default is 45 seconds; the Phase 10 reliability test measured a
        # 42-second pause after every crash. 10 seconds cuts that to about 10.
        "session.timeout.ms": 10000,
        # A heartbeat every 3 seconds, so a healthy consumer is never mistaken
        # for a dead one (the rule of thumb is a third of the session timeout)
        "heartbeat.interval.ms": 3000,
    }
    consumer = Consumer(settings)
    consumer.subscribe(topics)
    return consumer
