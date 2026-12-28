"
I am the message DescribeConfigsResponse of Apache Kafka, in the versions 1-4.

```
bytes := KafkaDescribeConfigsResponse new bytesInVersion: 4.
KafkaDescribeConfigsResponse fromBytes: bytes version: 4
```

KafkaCodeGenerator wrote me from protocol/messages/DescribeConfigsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDescribeConfigsResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'results'
	],
	#category : 'Kafka-Messages-DescribeConfigs',
	#package : 'Kafka-Messages',
	#tag : 'DescribeConfigs'
}

{ #category : 'versions' }
KafkaDescribeConfigsResponse class >> newestVersion [

	^ 4
]

{ #category : 'versions' }
KafkaDescribeConfigsResponse class >> oldestFlexibleVersion [

	^ 4
]

{ #category : 'versions' }
KafkaDescribeConfigsResponse class >> oldestVersion [

	^ 1
]

{ #category : 'initialization' }
KafkaDescribeConfigsResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	results := #(  )
]

{ #category : 'reading' }
KafkaDescribeConfigsResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	results := aReader arrayOf: [ KafkaDescribeConfigsResponseResult readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponse >> results [
	"The results for each resource."

	^ results
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponse >> results: anObject [

	results := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaDescribeConfigsResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter array: results do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
