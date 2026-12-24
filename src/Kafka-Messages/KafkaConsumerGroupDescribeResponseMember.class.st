"
I am the part Member of KafkaConsumerGroupDescribeResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ConsumerGroupDescribeResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerGroupDescribeResponseMember',
	#superclass : 'KafkaStruct',
	#instVars : [
		'memberId',
		'instanceId',
		'rackId',
		'memberEpoch',
		'clientId',
		'clientHost',
		'subscribedTopicNames',
		'subscribedTopicRegex',
		'assignment',
		'targetAssignment',
		'memberType'
	],
	#category : 'Kafka-Messages-ConsumerGroupDescribe',
	#package : 'Kafka-Messages',
	#tag : 'ConsumerGroupDescribe'
}

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> assignment [
	"The current assignment."

	^ assignment
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> assignment: anObject [

	assignment := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> clientHost [
	"The client host."

	^ clientHost
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> clientHost: anObject [

	clientHost := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> clientId [
	"The client ID."

	^ clientId
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> clientId: anObject [

	clientId := anObject
]

{ #category : 'initialization' }
KafkaConsumerGroupDescribeResponseMember >> initialize [

	super initialize.
	memberId := ''.
	memberEpoch := 0.
	clientId := ''.
	clientHost := ''.
	subscribedTopicNames := #(  ).
	assignment := KafkaConsumerGroupDescribeResponseAssignment new.
	targetAssignment := KafkaConsumerGroupDescribeResponseAssignment new.
	memberType := -1
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> instanceId [
	"The member instance ID."

	^ instanceId
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> instanceId: anObject [

	instanceId := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> memberEpoch [
	"The current member epoch."

	^ memberEpoch
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> memberEpoch: anObject [

	memberEpoch := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> memberId [
	"The member ID."

	^ memberId
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> memberId: anObject [

	memberId := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> memberType [
	"-1 for unknown. 0 for classic member. +1 for consumer member."

	^ memberType
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> memberType: anObject [

	memberType := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> rackId [
	"The member rack ID."

	^ rackId
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> rackId: anObject [

	rackId := anObject
]

{ #category : 'reading' }
KafkaConsumerGroupDescribeResponseMember >> readFrom: aReader version: version [

	memberId := aReader string.
	instanceId := aReader nullableString.
	rackId := aReader nullableString.
	memberEpoch := aReader int32.
	clientId := aReader string.
	clientHost := aReader string.
	subscribedTopicNames := aReader arrayOf: [ aReader string ].
	subscribedTopicRegex := aReader nullableString.
	assignment := KafkaConsumerGroupDescribeResponseAssignment readFrom: aReader version: version.
	targetAssignment := KafkaConsumerGroupDescribeResponseAssignment readFrom: aReader version: version.
	version >= 1 ifTrue: [ memberType := aReader int8 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> subscribedTopicNames [
	"The subscribed topic names."

	^ subscribedTopicNames
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> subscribedTopicNames: anObject [

	subscribedTopicNames := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> subscribedTopicRegex [
	"the subscribed topic regex otherwise or null of not provided."

	^ subscribedTopicRegex
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> subscribedTopicRegex: anObject [

	subscribedTopicRegex := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> targetAssignment [
	"The target assignment."

	^ targetAssignment
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseMember >> targetAssignment: anObject [

	targetAssignment := anObject
]

{ #category : 'writing' }
KafkaConsumerGroupDescribeResponseMember >> writeOn: aWriter version: version [

	aWriter string: memberId.
	aWriter nullableString: instanceId.
	aWriter nullableString: rackId.
	aWriter int32: memberEpoch.
	aWriter string: clientId.
	aWriter string: clientHost.
	aWriter array: subscribedTopicNames do: [ :each | aWriter string: each ].
	aWriter nullableString: subscribedTopicRegex.
	assignment writeOn: aWriter version: version.
	targetAssignment writeOn: aWriter version: version.
	version >= 1 ifTrue: [ aWriter int8: memberType ].
	self writeTagsOn: aWriter version: version
]
