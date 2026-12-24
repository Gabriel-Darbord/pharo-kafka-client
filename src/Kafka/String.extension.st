Extension { #name : 'String' }

{ #category : '*Kafka' }
String >> asKafkaBytes [
	"What a KafkaProducer sends for me."

	^ self utf8Encoded
]
