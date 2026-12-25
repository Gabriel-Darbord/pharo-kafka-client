"
I am the part OffsetFetchRequestGroup of KafkaOffsetFetchRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetFetchRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetFetchRequestGroup',
	#superclass : 'KafkaStruct',
	#instVars : [
		'groupId',
		'memberId',
		'memberEpoch',
		'topics'
	],
	#category : 'Kafka-Messages-OffsetFetch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetFetch'
}

{ #category : 'accessing' }
KafkaOffsetFetchRequestGroup >> groupId [
	"The group ID."

	^ groupId
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestGroup >> groupId: anObject [

	groupId := anObject
]

{ #category : 'initialization' }
KafkaOffsetFetchRequestGroup >> initialize [

	super initialize.
	groupId := ''.
	memberEpoch := -1.
	topics := #(  )
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestGroup >> memberEpoch [
	"The member epoch if using the new consumer protocol (KIP-848)."

	^ memberEpoch
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestGroup >> memberEpoch: anObject [

	memberEpoch := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestGroup >> memberId [
	"The member id."

	^ memberId
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestGroup >> memberId: anObject [

	memberId := anObject
]

{ #category : 'reading' }
KafkaOffsetFetchRequestGroup >> readFrom: aReader version: version [

	groupId := aReader string.
	version >= 9 ifTrue: [ memberId := aReader nullableString ].
	version >= 9 ifTrue: [ memberEpoch := aReader int32 ].
	topics := aReader nullableArrayOf: [ KafkaOffsetFetchRequestTopics readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestGroup >> topics [
	"Each topic we would like to fetch offsets for, or null to fetch offsets for all topics."

	^ topics
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestGroup >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaOffsetFetchRequestGroup >> writeOn: aWriter version: version [

	aWriter string: groupId.
	version >= 9 ifTrue: [ aWriter nullableString: memberId ].
	version >= 9 ifTrue: [ aWriter int32: memberEpoch ].
	aWriter nullableArray: topics do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
