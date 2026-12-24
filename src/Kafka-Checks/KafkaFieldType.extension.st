Extension { #name : 'KafkaFieldType' }

{ #category : '*Kafka-Checks' }
KafkaFieldType >> fromJson: anObject version: version [

	^ self subclassResponsibility
]

{ #category : '*Kafka-Checks' }
KafkaFieldType >> jsonFor: anObject version: version [
	"The value in the JSON form of Apache Kafka. anObject is not nil."

	^ self subclassResponsibility
]

{ #category : '*Kafka-Checks' }
KafkaFieldType >> randomFrom: aKafkaRandomValues version: version [

	^ self subclassResponsibility
]
