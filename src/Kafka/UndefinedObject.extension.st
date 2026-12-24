Extension { #name : 'UndefinedObject' }

{ #category : '*Kafka' }
UndefinedObject >> asKafkaBytes [
	"A record can be without a key, and without a value."

	^ nil
]
