Extension { #name : 'KafkaSizedType' }

{ #category : '*Kafka-Checks' }
KafkaSizedType >> fromJson: anObject version: version [

	^ name = 'string'
		  ifTrue: [ anObject ]
		  ifFalse: [ anObject base64Decoded ]
]

{ #category : '*Kafka-Checks' }
KafkaSizedType >> jsonFor: anObject version: version [

	^ name = 'string'
		  ifTrue: [ anObject ]
		  ifFalse: [ anObject base64Encoded ]
]

{ #category : '*Kafka-Checks' }
KafkaSizedType >> randomFrom: aKafkaRandomValues version: version [

	^ name = 'string'
		  ifTrue: [ aKafkaRandomValues string ]
		  ifFalse: [ aKafkaRandomValues bytes ]
]
