"
I am the message IncrementalAlterConfigsResponse of Apache Kafka, in the versions 0-1.

```
bytes := KafkaIncrementalAlterConfigsResponse new bytesInVersion: 1.
KafkaIncrementalAlterConfigsResponse fromBytes: bytes version: 1
```

KafkaCodeGenerator wrote me from protocol/messages/IncrementalAlterConfigsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaIncrementalAlterConfigsResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'responses'
	],
	#category : 'Kafka-Messages-IncrementalAlterConfigs',
	#package : 'Kafka-Messages',
	#tag : 'IncrementalAlterConfigs'
}

{ #category : 'versions' }
KafkaIncrementalAlterConfigsResponse class >> newestVersion [

	^ 1
]

{ #category : 'versions' }
KafkaIncrementalAlterConfigsResponse class >> oldestFlexibleVersion [

	^ 1
]

{ #category : 'versions' }
KafkaIncrementalAlterConfigsResponse class >> oldestVersion [

	^ 0
]

{ #category : 'initialization' }
KafkaIncrementalAlterConfigsResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	responses := #(  )
]

{ #category : 'reading' }
KafkaIncrementalAlterConfigsResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	responses := aReader arrayOf: [ KafkaIncrementalAlterConfigsResponseAlterConfigsResource readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponse >> responses [
	"The responses for each resource."

	^ responses
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponse >> responses: anObject [

	responses := anObject
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponse >> throttleTimeMs [
	"Duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaIncrementalAlterConfigsResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter array: responses do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
