Extension { #name : 'KafkaRecord' }

{ #category : '*Kafka-Inspector' }
KafkaRecord >> inspectionHeaders: aBuilder [

	<inspectorPresentationOrder: 1 title: 'Headers'>
	^ aBuilder newTable
		  addColumn: (SpStringTableColumn title: 'Name' evaluated: [ :each | each key ]);
		  addColumn: (SpStringTableColumn title: 'Value' evaluated: [ :each | self inspectorTextOf: each value ]);
		  items: self headers;
		  yourself
]

{ #category : '*Kafka-Inspector' }
KafkaRecord >> inspectionHeadersContext: aContext [

	aContext active: self headers isNotEmpty
]

{ #category : '*Kafka-Inspector' }
KafkaRecord >> inspectionValue: aBuilder [

	<inspectorPresentationOrder: 0 title: 'Value'>
	^ aBuilder newText
		  text: self inspectorValue;
		  beNotEditable;
		  yourself
]

{ #category : '*Kafka-Inspector' }
KafkaRecord >> inspectorKey [

	^ self inspectorTextOf: key
]

{ #category : '*Kafka-Inspector' }
KafkaRecord >> inspectorTextOf: anObject [
	"Bytes as text, when they are text. A decoder can have made any other object of them."

	anObject ifNil: [ ^ '' ].
	anObject isString ifTrue: [ ^ anObject ].
	^ [ anObject utf8Decoded ]
		  on: Error
		  do: [ anObject printString ]
]

{ #category : '*Kafka-Inspector' }
KafkaRecord >> inspectorTime [

	^ self time ifNil: [ '' ] ifNotNil: [ :when |
			  String streamContents: [ :stream |
					  | local |
					  local := when asLocal.
					  local printYMDOn: stream.
					  stream space.
					  local printHMSOn: stream ] ]
]

{ #category : '*Kafka-Inspector' }
KafkaRecord >> inspectorValue [

	^ self inspectorTextOf: value
]
