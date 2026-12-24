"
I am the message ConsumerGroupDescribeRequest of Apache Kafka, in the versions 0-1.

```
bytes := KafkaConsumerGroupDescribeRequest new bytesInVersion: 1.
KafkaConsumerGroupDescribeRequest fromBytes: bytes version: 1
```

KafkaCodeGenerator wrote me from protocol/messages/ConsumerGroupDescribeRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerGroupDescribeRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'groupIds',
		'includeAuthorizedOperations'
	],
	#category : 'Kafka-Messages-ConsumerGroupDescribe',
	#package : 'Kafka-Messages',
	#tag : 'ConsumerGroupDescribe'
}

{ #category : 'accessing' }
KafkaConsumerGroupDescribeRequest class >> apiKey [

	^ 69
]

{ #category : 'versions' }
KafkaConsumerGroupDescribeRequest class >> newestVersion [

	^ 1
]

{ #category : 'versions' }
KafkaConsumerGroupDescribeRequest class >> oldestFlexibleVersion [

	^ 0
]

{ #category : 'versions' }
KafkaConsumerGroupDescribeRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeRequest class >> responseClass [

	^ KafkaConsumerGroupDescribeResponse
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeRequest >> groupIds [
	"The ids of the groups to describe."

	^ groupIds
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeRequest >> groupIds: anObject [

	groupIds := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeRequest >> includeAuthorizedOperations [
	"Whether to include authorized operations."

	^ includeAuthorizedOperations
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeRequest >> includeAuthorizedOperations: anObject [

	includeAuthorizedOperations := anObject
]

{ #category : 'initialization' }
KafkaConsumerGroupDescribeRequest >> initialize [

	super initialize.
	groupIds := #(  ).
	includeAuthorizedOperations := false
]

{ #category : 'reading' }
KafkaConsumerGroupDescribeRequest >> readFrom: aReader version: version [

	groupIds := aReader arrayOf: [ aReader string ].
	includeAuthorizedOperations := aReader boolean.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaConsumerGroupDescribeRequest >> writeOn: aWriter version: version [

	aWriter array: groupIds do: [ :each | aWriter string: each ].
	aWriter boolean: includeAuthorizedOperations.
	self writeTagsOn: aWriter version: version
]
