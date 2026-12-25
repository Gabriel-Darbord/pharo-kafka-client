"
I am the part DescribedGroupMember of KafkaDescribeGroupsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/DescribeGroupsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDescribeGroupsResponseDescribedGroupMember',
	#superclass : 'KafkaStruct',
	#instVars : [
		'memberId',
		'groupInstanceId',
		'clientId',
		'clientHost',
		'memberMetadata',
		'memberAssignment'
	],
	#category : 'Kafka-Messages-DescribeGroups',
	#package : 'Kafka-Messages',
	#tag : 'DescribeGroups'
}

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> clientHost [
	"The client host."

	^ clientHost
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> clientHost: anObject [

	clientHost := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> clientId [
	"The client ID used in the member's latest join group request."

	^ clientId
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> clientId: anObject [

	clientId := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> groupInstanceId [
	"The unique identifier of the consumer instance provided by end user."

	^ groupInstanceId
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> groupInstanceId: anObject [

	groupInstanceId := anObject
]

{ #category : 'initialization' }
KafkaDescribeGroupsResponseDescribedGroupMember >> initialize [

	super initialize.
	memberId := ''.
	clientId := ''.
	clientHost := ''.
	memberMetadata := #[  ].
	memberAssignment := #[  ]
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> memberAssignment [
	"The current assignment provided by the group leader."

	^ memberAssignment
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> memberAssignment: anObject [

	memberAssignment := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> memberId [
	"The member id."

	^ memberId
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> memberId: anObject [

	memberId := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> memberMetadata [
	"The metadata corresponding to the current group protocol in use."

	^ memberMetadata
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> memberMetadata: anObject [

	memberMetadata := anObject
]

{ #category : 'reading' }
KafkaDescribeGroupsResponseDescribedGroupMember >> readFrom: aReader version: version [

	memberId := aReader string.
	version >= 4 ifTrue: [ groupInstanceId := aReader nullableString ].
	clientId := aReader string.
	clientHost := aReader string.
	memberMetadata := aReader bytesValue.
	memberAssignment := aReader bytesValue.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaDescribeGroupsResponseDescribedGroupMember >> writeOn: aWriter version: version [

	aWriter string: memberId.
	version >= 4 ifTrue: [ aWriter nullableString: groupInstanceId ].
	aWriter string: clientId.
	aWriter string: clientHost.
	aWriter bytesValue: memberMetadata.
	aWriter bytesValue: memberAssignment.
	self writeTagsOn: aWriter version: version
]
