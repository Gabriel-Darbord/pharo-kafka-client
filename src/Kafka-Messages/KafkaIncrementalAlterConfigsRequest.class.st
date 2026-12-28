"
I am the message IncrementalAlterConfigsRequest of Apache Kafka, in the versions 0-1.

```
bytes := KafkaIncrementalAlterConfigsRequest new bytesInVersion: 1.
KafkaIncrementalAlterConfigsRequest fromBytes: bytes version: 1
```

KafkaCodeGenerator wrote me from protocol/messages/IncrementalAlterConfigsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaIncrementalAlterConfigsRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'resources',
		'validateOnly'
	],
	#category : 'Kafka-Messages-IncrementalAlterConfigs',
	#package : 'Kafka-Messages',
	#tag : 'IncrementalAlterConfigs'
}

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequest class >> apiKey [

	^ 44
]

{ #category : 'versions' }
KafkaIncrementalAlterConfigsRequest class >> newestVersion [

	^ 1
]

{ #category : 'versions' }
KafkaIncrementalAlterConfigsRequest class >> oldestFlexibleVersion [

	^ 1
]

{ #category : 'versions' }
KafkaIncrementalAlterConfigsRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequest class >> responseClass [

	^ KafkaIncrementalAlterConfigsResponse
]

{ #category : 'initialization' }
KafkaIncrementalAlterConfigsRequest >> initialize [

	super initialize.
	resources := #(  ).
	validateOnly := false
]

{ #category : 'reading' }
KafkaIncrementalAlterConfigsRequest >> readFrom: aReader version: version [

	resources := aReader arrayOf: [ KafkaIncrementalAlterConfigsRequestAlterConfigsResource readFrom: aReader version: version ].
	validateOnly := aReader boolean.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequest >> resources [
	"The incremental updates for each resource."

	^ resources
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequest >> resources: anObject [

	resources := anObject
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequest >> validateOnly [
	"True if we should validate the request, but not change the configurations."

	^ validateOnly
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequest >> validateOnly: anObject [

	validateOnly := anObject
]

{ #category : 'writing' }
KafkaIncrementalAlterConfigsRequest >> writeOn: aWriter version: version [

	aWriter array: resources do: [ :each | each writeOn: aWriter version: version ].
	aWriter boolean: validateOnly.
	self writeTagsOn: aWriter version: version
]
