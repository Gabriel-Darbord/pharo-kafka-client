"
I am the message ConsumerGroupDescribeResponse of Apache Kafka, in the versions 0-1.

```
bytes := KafkaConsumerGroupDescribeResponse new bytesInVersion: 1.
KafkaConsumerGroupDescribeResponse fromBytes: bytes version: 1
```

KafkaCodeGenerator wrote me from protocol/messages/ConsumerGroupDescribeResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerGroupDescribeResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'groups'
	],
	#category : 'Kafka-Messages-ConsumerGroupDescribe',
	#package : 'Kafka-Messages',
	#tag : 'ConsumerGroupDescribe'
}

{ #category : 'versions' }
KafkaConsumerGroupDescribeResponse class >> newestVersion [

	^ 1
]

{ #category : 'versions' }
KafkaConsumerGroupDescribeResponse class >> oldestFlexibleVersion [

	^ 0
]

{ #category : 'versions' }
KafkaConsumerGroupDescribeResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponse >> groups [
	"Each described group."

	^ groups
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponse >> groups: anObject [

	groups := anObject
]

{ #category : 'initialization' }
KafkaConsumerGroupDescribeResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	groups := #(  )
]

{ #category : 'reading' }
KafkaConsumerGroupDescribeResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	groups := aReader arrayOf: [ KafkaConsumerGroupDescribeResponseDescribedGroup readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaConsumerGroupDescribeResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter array: groups do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
