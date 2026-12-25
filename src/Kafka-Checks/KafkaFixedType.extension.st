Extension { #name : 'KafkaFixedType' }

{ #category : '*Kafka-Checks' }
KafkaFixedType >> fromJson: anObject version: version [

	name = 'uuid' ifFalse: [ ^ anObject ].
	^ UUID new
		  uuidData: (((anObject copyReplaceAll: '-' with: '+') copyReplaceAll: '_' with: '/') , '==') base64Decoded;
		  yourself
]

{ #category : '*Kafka-Checks' }
KafkaFixedType >> jsonFor: anObject version: version [

	^ name = 'uuid'
		  ifTrue: [ ((anObject uuidData base64Encoded copyReplaceAll: '+' with: '-') copyReplaceAll: '/' with: '_') first: 22 ]
		  ifFalse: [ anObject ]
]

{ #category : '*Kafka-Checks' }
KafkaFixedType >> randomFrom: aKafkaRandomValues version: version [

	name = 'bool' ifTrue: [ ^ aKafkaRandomValues onceIn: 2 ].
	name = 'uuid' ifTrue: [
			^ (aKafkaRandomValues onceIn: 4)
				  ifTrue: [ UUID nilUUID ]
				  ifFalse: [
						  UUID new
							  uuidData: (aKafkaRandomValues bytes: 16);
							  yourself ] ].
	^ aKafkaRandomValues numberOfBits: (name select: [ :each | each isDigit ]) asInteger signed: name first = $i
]
