Extension { #name : 'KafkaStructType' }

{ #category : '*Kafka-Checks' }
KafkaStructType >> fieldsIn: version [

	^ fields select: [ :each | each versions includes: version ]
]

{ #category : '*Kafka-Checks' }
KafkaStructType >> fromJson: aDictionary version: version [
	"A tagged field that is absent keeps its default value."

	| struct |
	struct := self loadedClass new.
	(self fieldsIn: version) do: [ :each |
			aDictionary at: each variableName ifPresent: [ :json |
				struct perform: each variableName asSymbol asMutator with: (json ifNotNil: [ each type fromJson: json version: version ]) ] ].
	^ struct
]

{ #category : '*Kafka-Checks' }
KafkaStructType >> jsonFor: aKafkaStruct version: version [

	| json |
	json := OrderedDictionary new.
	(self fieldsIn: version) do: [ :each |
			json
				at: each variableName
				put: ((aKafkaStruct perform: each variableName asSymbol) ifNotNil: [ :value | each type jsonFor: value version: version ]) ].
	^ json
]

{ #category : '*Kafka-Checks' }
KafkaStructType >> loadedClass [

	^ self class environment at: self className asSymbol
]

{ #category : '*Kafka-Checks' }
KafkaStructType >> randomFrom: aKafkaRandomValues version: version [
	"Half of the tagged fields keep their default value."

	| struct |
	struct := self loadedClass new.
	(self fieldsIn: version) do: [ :each |
			(each isTagged and: [ aKafkaRandomValues onceIn: 2 ]) ifFalse: [
				struct perform: each variableName asSymbol asMutator with: (each randomFrom: aKafkaRandomValues version: version) ] ].
	^ struct
]
