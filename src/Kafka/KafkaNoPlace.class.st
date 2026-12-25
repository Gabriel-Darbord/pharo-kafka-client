"
A consumer does not know where to read. The group has no offset for a partition, or the broker has no record there any more, and the user wants to be told: see KafkaConsumer>>#startsAt:. Or the consumer was sent to a partition that it does not have.
"
Class {
	#name : 'KafkaNoPlace',
	#superclass : 'KafkaError',
	#category : 'Kafka-Errors',
	#package : 'Kafka',
	#tag : 'Errors'
}
