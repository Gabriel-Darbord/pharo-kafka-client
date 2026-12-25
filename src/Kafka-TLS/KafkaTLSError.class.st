"
I am signaled when TLS refuses a connection: the certificate of the broker is not accepted, the broker does not accept the one of the client, or a file cannot be read. Trying again does not help, so the client does not.

```
[ admin topics ] on: KafkaTLSError do: [ :error | error messageText ]
```
"
Class {
	#name : 'KafkaTLSError',
	#superclass : 'KafkaError',
	#category : 'Kafka-TLS',
	#package : 'Kafka-TLS'
}
