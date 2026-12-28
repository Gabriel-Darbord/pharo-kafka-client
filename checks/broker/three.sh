#!/bin/bash
# Starts three brokers of Apache Kafka for a check, in one container of the
# image apache/kafka. Each is a process of its own, and its process number is in
# /tmp/broker-1.pid, /tmp/broker-2.pid and /tmp/broker-3.pid, so that a check can
# kill one. "/tmp/start-broker.sh 1" starts it again, with the records that it had.
#
# The ports on the host must be known before the brokers start. They are read
# from the file /tmp/ports, and the script waits for it:
#
#   BROKER1_PORT=... BROKER2_PORT=... BROKER3_PORT=...   (19092, 19093 and 19094 in the container)
#
# In the container, the brokers are at localhost:9092, 9093 and 9094.
set -e

echo "Waiting for the ports"
until [ -s /tmp/ports ]; do sleep 0.1; done
. /tmp/ports

for node in 1 2 3; do
  port=BROKER${node}_PORT
  cat > /tmp/server-$node.properties <<END
process.roles=broker,controller
node.id=$node
controller.quorum.voters=1@localhost:29091,2@localhost:29092,3@localhost:29093
controller.listener.names=CONTROLLER
inter.broker.listener.name=INSIDE
listeners=INSIDE://:$((9091 + node)),CONTROLLER://:$((29090 + node)),CLIENT://:$((19091 + node))
advertised.listeners=INSIDE://localhost:$((9091 + node)),CLIENT://127.0.0.1:${!port}
listener.security.protocol.map=INSIDE:PLAINTEXT,CONTROLLER:PLAINTEXT,CLIENT:PLAINTEXT
broker.heartbeat.interval.ms=500
broker.session.timeout.ms=2000
log.dirs=/tmp/kafka-logs-$node
num.partitions=3
default.replication.factor=3
min.insync.replicas=2
offsets.topic.num.partitions=5
offsets.topic.replication.factor=3
transaction.state.log.num.partitions=5
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
END
  /opt/kafka/bin/kafka-storage.sh format --cluster-id MkU3OEVBNTcwNTJENDM2Qk \
    --config /tmp/server-$node.properties
done

cat > /tmp/start-broker.sh <<'END'
#!/bin/bash
# What the broker says goes to the log of the container, whoever starts it.
export KAFKA_HEAP_OPTS="-Xms256m -Xmx512m"
LOG_DIR=/tmp/logs-$1 /opt/kafka/bin/kafka-server-start.sh /tmp/server-$1.properties \
  > /proc/1/fd/1 2> /proc/1/fd/2 &
echo $! > /tmp/broker-$1.pid
END
chmod +x /tmp/start-broker.sh

for node in 1 2 3; do
  /tmp/start-broker.sh $node
done

# The container lives until it is removed, also when no broker is left.
sleep infinity
