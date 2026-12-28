"""The records that a client of librdkafka writes and reads, for a comparison.

    python records.py read <brokers> <topic>
    python records.py write <brokers> <topic> <count> <seed> <codec> ...

It writes so many records with each codec. Both commands print one line for each
record: its partition, its offset, its time in milliseconds, its key, its value
and its headers. Keys and values are in base64, and a minus stands for null.
"""

import base64
import random
import sys

from confluent_kafka import Consumer, Producer, TopicPartition

ALPHABET = "abc XYZ 0123456789 éßø 漢字 🙂"


def text(value):
    return "-" if value is None else "=" + base64.b64encode(value).decode()


def line(message, headers):
    headers = " ".join(f"{text(name.encode())}:{text(value)}" for name, value in headers or [])
    return "\t".join(
        [
            str(message.partition()),
            str(message.offset()),
            str(message.timestamp()[1]),
            text(message.key()),
            text(message.value()),
            headers,
        ]
    )


def read(brokers, topic):
    consumer = Consumer(
        {"bootstrap.servers": brokers, "group.id": "none", "enable.auto.commit": False, "check.crcs": True}
    )
    partitions = consumer.list_topics(topic, timeout=30).topics[topic].partitions
    ends = {each: consumer.get_watermark_offsets(TopicPartition(topic, each), timeout=30)[1] for each in partitions}
    left = {each: end for each, end in ends.items() if end > 0}
    consumer.assign([TopicPartition(topic, each, 0) for each in left])
    while left:
        for message in consumer.consume(1000, timeout=30):
            if message.error():
                raise RuntimeError(message.error())
            print(line(message, message.headers()))
            if message.offset() + 1 >= left[message.partition()]:
                del left[message.partition()]
    consumer.close()


def write(brokers, topic, count, choose, codec):
    sizes = [10, 10, 10, 100, 100, 1000]

    def words(limit):
        return "".join(choose.choices(ALPHABET, k=choose.randrange(limit)))

    def delivered(headers):
        # The message of a report has no headers, so they are kept here.
        def report(error, message):
            if error:
                raise RuntimeError(error)
            print(line(message, headers))

        return report

    producer = Producer({"bootstrap.servers": brokers, "enable.idempotence": True, "compression.type": codec})
    for _ in range(count):
        key = None if choose.randrange(10) == 0 else words(20).encode()
        value = None if choose.randrange(50) == 0 else words(choose.choice(sizes)).encode()
        if choose.randrange(1000) == 0:
            value = choose.randbytes(choose.randrange(200_000))
        headers = [
            (words(10), None if choose.randrange(10) == 0 else choose.randbytes(choose.randrange(20)))
            for _ in range(choose.randrange(4))
        ]
        while True:
            try:
                producer.produce(topic, value, key, headers=headers, on_delivery=delivered(headers))
                break
            except BufferError:
                producer.poll(1)
        producer.poll(0)
    producer.flush()


if __name__ == "__main__":
    command, *arguments = sys.argv[1:]
    if command == "read":
        read(*arguments)
    else:
        brokers, topic, count, seed, *codecs = arguments
        choose = random.Random(int(seed))
        for codec in codecs:
            write(brokers, topic, int(count), choose, codec)
