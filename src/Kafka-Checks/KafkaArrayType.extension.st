Extension { #name : 'KafkaArrayType' }

{ #category : '*Kafka-Checks' }
KafkaArrayType >> fromJson: anObject version: version [

	^ anObject collect: [ :each | elementType fromJson: each version: version ]
]

{ #category : '*Kafka-Checks' }
KafkaArrayType >> jsonFor: anObject version: version [

	^ anObject collect: [ :each | elementType jsonFor: each version: version ]
]

{ #category : '*Kafka-Checks' }
KafkaArrayType >> randomFrom: aKafkaRandomValues version: version [

	^ (2 to: (aKafkaRandomValues upTo: 4)) collect: [ :index | elementType randomFrom: aKafkaRandomValues version: version ]
]
