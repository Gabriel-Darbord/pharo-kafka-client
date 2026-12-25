"
I am a whole message, as one file of Apache Kafka describes it.

```
message := (KafkaDescriptions in: 'protocol' asFileReference) messageNamed: 'MetadataRequest'.
message apiKey ""=> 3""
```

- kind: 'request', 'response', 'header' or 'data';
- structs: my parts, in the order in which the file names them.
"
Class {
	#name : 'KafkaMessageType',
	#superclass : 'KafkaStructType',
	#instVars : [
		'kind',
		'apiKey',
		'flexibleVersions',
		'structs'
	],
	#category : 'Kafka-Generator-Descriptions',
	#package : 'Kafka-Generator',
	#tag : 'Descriptions'
}

{ #category : 'instance creation' }
KafkaMessageType class >> fromDescription: aDictionary [

	^ self new readDescription: aDictionary
]

{ #category : 'initialization' }
KafkaMessageType >> addStructNamed: aString versions: aRange [

	^ structs add: (KafkaStructType new
			   setName: aString message: self versions: aRange;
			   yourself)
]

{ #category : 'accessing' }
KafkaMessageType >> apiKey [
	"nil when I am neither a request nor a response."

	^ apiKey
]

{ #category : 'accessing' }
KafkaMessageType >> className [

	^ 'Kafka' , name
]

{ #category : 'accessing' }
KafkaMessageType >> flexibleVersions [

	^ flexibleVersions
]

{ #category : 'initialization' }
KafkaMessageType >> initialize [

	super initialize.
	structs := OrderedCollection new
]

{ #category : 'testing' }
KafkaMessageType >> isRequest [

	^ kind = 'request'
]

{ #category : 'testing' }
KafkaMessageType >> isResponse [

	^ kind = 'response'
]

{ #category : 'accessing' }
KafkaMessageType >> kind [

	^ kind
]

{ #category : 'initialization' }
KafkaMessageType >> readDescription: aDictionary [
	"The shared structures come first, because a field only names them."

	| shared |
	self setName: (aDictionary at: 'name') message: self versions: (KafkaVersionRange fromString: (aDictionary at: 'validVersions')).
	kind := aDictionary at: 'type'.
	apiKey := aDictionary at: 'apiKey' ifAbsent: [ nil ].
	flexibleVersions := KafkaVersionRange fromString: (aDictionary at: 'flexibleVersions').
	shared := aDictionary at: 'commonStructs' ifAbsent: [ #(  ) ].
	shared do: [ :each |
		self addStructNamed: (each at: 'name') versions: versions & (KafkaVersionRange fromString: (each at: 'versions')) ].
	shared do: [ :each | (self structNamed: (each at: 'name')) readFields: (each at: 'fields') ].
	self readFields: (aDictionary at: 'fields')
]

{ #category : 'accessing' }
KafkaMessageType >> responseClassName [

	^ 'Kafka{1}Response' format: { (name withoutSuffix: 'Request') }
]

{ #category : 'accessing' }
KafkaMessageType >> structNamed: aString [

	^ structs detect: [ :each | each name = aString ]
]

{ #category : 'accessing' }
KafkaMessageType >> structs [

	^ structs
]
