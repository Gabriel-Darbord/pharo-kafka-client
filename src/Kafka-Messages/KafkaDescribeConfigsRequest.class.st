"
I am the message DescribeConfigsRequest of Apache Kafka, in the versions 1-4.

```
bytes := KafkaDescribeConfigsRequest new bytesInVersion: 4.
KafkaDescribeConfigsRequest fromBytes: bytes version: 4
```

KafkaCodeGenerator wrote me from protocol/messages/DescribeConfigsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDescribeConfigsRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'resources',
		'includeSynonyms',
		'includeDocumentation'
	],
	#category : 'Kafka-Messages-DescribeConfigs',
	#package : 'Kafka-Messages',
	#tag : 'DescribeConfigs'
}

{ #category : 'accessing' }
KafkaDescribeConfigsRequest class >> apiKey [

	^ 32
]

{ #category : 'versions' }
KafkaDescribeConfigsRequest class >> newestVersion [

	^ 4
]

{ #category : 'versions' }
KafkaDescribeConfigsRequest class >> oldestFlexibleVersion [

	^ 4
]

{ #category : 'versions' }
KafkaDescribeConfigsRequest class >> oldestVersion [

	^ 1
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequest class >> responseClass [

	^ KafkaDescribeConfigsResponse
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequest >> includeDocumentation [
	"True if we should include configuration documentation."

	^ includeDocumentation
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequest >> includeDocumentation: anObject [

	includeDocumentation := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequest >> includeSynonyms [
	"True if we should include all synonyms."

	^ includeSynonyms
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequest >> includeSynonyms: anObject [

	includeSynonyms := anObject
]

{ #category : 'initialization' }
KafkaDescribeConfigsRequest >> initialize [

	super initialize.
	resources := #(  ).
	includeSynonyms := false.
	includeDocumentation := false
]

{ #category : 'reading' }
KafkaDescribeConfigsRequest >> readFrom: aReader version: version [

	resources := aReader arrayOf: [ KafkaDescribeConfigsRequestResource readFrom: aReader version: version ].
	includeSynonyms := aReader boolean.
	version >= 3 ifTrue: [ includeDocumentation := aReader boolean ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequest >> resources [
	"The resources whose configurations we want to describe."

	^ resources
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequest >> resources: anObject [

	resources := anObject
]

{ #category : 'writing' }
KafkaDescribeConfigsRequest >> writeOn: aWriter version: version [

	aWriter array: resources do: [ :each | each writeOn: aWriter version: version ].
	aWriter boolean: includeSynonyms.
	version >= 3
		ifTrue: [ aWriter boolean: includeDocumentation ]
		ifFalse: [ includeDocumentation ifTrue: [ self refuse: 'includeDocumentation' version: version ] ].
	self writeTagsOn: aWriter version: version
]
