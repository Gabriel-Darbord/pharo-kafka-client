#!/bin/bash
# Starts one broker of Apache Kafka for checks, in the image apache/kafka.
#
# It has a listener for each way to connect. The ports on the host must be known
# before the broker starts, because it tells them to its clients. They are read
# from the file /tmp/ports, and the script waits for it:
#
#   CLIENT_PORT=...    no security               (19092 in the container)
#   TLS_PORT=...       TLS                       (19093)
#   MUTUAL_PORT=...    TLS with a client certificate  (19094)
#   PASSWORD_PORT=...  a password without TLS    (19095)
#   SECRET_PORT=...    a password with TLS       (19096)
#
# The user is "ana" with the password "s3=cret", for PLAIN and for SCRAM.
# The certificates are made here, for this container only. They are in /tmp/tls.
#
# When the broker ends, or is killed, it starts again with the same records.
#
# It notices after 10 seconds that a member of a group is gone, and not after 45, and
# after 2 seconds that a broker was killed, and not after 9. So the checks wait less.
set -e

echo "Waiting for the ports"
until [ -s /tmp/ports ]; do sleep 0.1; done
. /tmp/ports

if [ ! -e /tmp/server.properties ]; then
  mkdir -p /tmp/tls
  cd /tmp/tls
  for authority in ca other; do
    openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=$authority" \
      -keyout $authority.key -out $authority.pem 2> /dev/null
  done
  echo "subjectAltName=DNS:localhost,IP:127.0.0.1" > names
  for owner in server client; do
    openssl req -newkey rsa:2048 -nodes -subj "/CN=$owner" -keyout $owner.key -out $owner.request 2> /dev/null
    openssl x509 -req -in $owner.request -CA ca.pem -CAkey ca.key -CAcreateserial -days 30 \
      -extfile names -out $owner.pem 2> /dev/null
  done
  cat server.key server.pem > server-store.pem
  chmod 644 *

  cat > /tmp/server.properties <<END
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
controller.listener.names=CONTROLLER
inter.broker.listener.name=INSIDE
listeners=INSIDE://:9092,CONTROLLER://:9093,CLIENT://:19092,TLS://:19093,MUTUAL://:19094,PASSWORD://:19095,SECRET://:19096
advertised.listeners=INSIDE://localhost:9092,CLIENT://127.0.0.1:$CLIENT_PORT,TLS://127.0.0.1:$TLS_PORT,MUTUAL://127.0.0.1:$MUTUAL_PORT,PASSWORD://127.0.0.1:$PASSWORD_PORT,SECRET://127.0.0.1:$SECRET_PORT
listener.security.protocol.map=INSIDE:PLAINTEXT,CONTROLLER:PLAINTEXT,CLIENT:PLAINTEXT,TLS:SSL,MUTUAL:SSL,PASSWORD:SASL_PLAINTEXT,SECRET:SASL_SSL
ssl.keystore.type=PEM
ssl.keystore.location=/tmp/tls/server-store.pem
ssl.truststore.type=PEM
ssl.truststore.location=/tmp/tls/ca.pem
listener.name.mutual.ssl.client.auth=required
sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512
listener.name.password.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required user_ana="s3=cret";
listener.name.password.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.password.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.secret.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required user_ana="s3=cret";
listener.name.secret.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.secret.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.password.scram-sha-256.connections.max.reauth.ms=2000
broker.heartbeat.interval.ms=500
broker.session.timeout.ms=2000
group.consumer.min.heartbeat.interval.ms=1000
group.consumer.heartbeat.interval.ms=1000
group.consumer.min.session.timeout.ms=6000
group.consumer.session.timeout.ms=10000
log.dirs=/tmp/kafka-logs
num.partitions=3
offsets.topic.num.partitions=5
offsets.topic.replication.factor=1
transaction.state.log.num.partitions=5
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
END
  /opt/kafka/bin/kafka-storage.sh format --cluster-id MkU3OEVBNTcwNTJENDM2Qk \
    --config /tmp/server.properties \
    --add-scram 'SCRAM-SHA-256=[name=ana,password="s3=cret"]' \
    --add-scram 'SCRAM-SHA-512=[name=ana,password="s3=cret"]'
fi

trap 'kill $(cat /tmp/broker.pid); exit' TERM INT
while true; do
  /opt/kafka/bin/kafka-server-start.sh /tmp/server.properties &
  echo $! > /tmp/broker.pid
  wait $! || true
  echo "The broker ended, and starts again"
done
