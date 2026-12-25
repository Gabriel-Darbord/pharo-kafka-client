"
I am the part DescribedGroup of KafkaDescribeGroupsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/DescribeGroupsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDescribeGroupsResponseDescribedGroup',
	#superclass : 'KafkaStruct',
	#instVars : [
		'errorCode',
		'errorMessage',
		'groupId',
		'groupState',
		'protocolType',
		'protocolData',
		'members',
		'authorizedOperations'
	],
	#category : 'Kafka-Messages-DescribeGroups',
	#package : 'Kafka-Messages',
	#tag : 'DescribeGroups'
}

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> authorizedOperations [
	"32-bit bitfield to represent authorized operations for this group."

	^ authorizedOperations
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> authorizedOperations: anObject [

	authorizedOperations := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> errorCode [
	"The describe error, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> errorMessage [
	"The describe error message, or null if there was no error."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> groupId [
	"The group ID string."

	^ groupId
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> groupId: anObject [

	groupId := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> groupState [
	"The group state string, or the empty string."

	^ groupState
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> groupState: anObject [

	groupState := anObject
]

{ #category : 'initialization' }
KafkaDescribeGroupsResponseDescribedGroup >> initialize [

	super initialize.
	errorCode := 0.
	groupId := ''.
	groupState := ''.
	protocolType := ''.
	protocolData := ''.
	members := #(  ).
	authorizedOperations := -2147483648
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> members [
	"The group members."

	^ members
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> members: anObject [

	members := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> protocolData [
	"The group protocol data, or the empty string."

	^ protocolData
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> protocolData: anObject [

	protocolData := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> protocolType [
	"The group protocol type, or the empty string."

	^ protocolType
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponseDescribedGroup >> protocolType: anObject [

	protocolType := anObject
]

{ #category : 'reading' }
KafkaDescribeGroupsResponseDescribedGroup >> readFrom: aReader version: version [

	errorCode := aReader int16.
	version >= 6 ifTrue: [ errorMessage := aReader nullableString ].
	groupId := aReader string.
	groupState := aReader string.
	protocolType := aReader string.
	protocolData := aReader string.
	members := aReader arrayOf: [ KafkaDescribeGroupsResponseDescribedGroupMember readFrom: aReader version: version ].
	version >= 3 ifTrue: [ authorizedOperations := aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaDescribeGroupsResponseDescribedGroup >> writeOn: aWriter version: version [

	aWriter int16: errorCode.
	version >= 6
		ifTrue: [ aWriter nullableString: errorMessage ]
		ifFalse: [ errorMessage ifNotNil: [ self refuse: 'errorMessage' version: version ] ].
	aWriter string: groupId.
	aWriter string: groupState.
	aWriter string: protocolType.
	aWriter string: protocolData.
	aWriter array: members do: [ :each | each writeOn: aWriter version: version ].
	version >= 3
		ifTrue: [ aWriter int32: authorizedOperations ]
		ifFalse: [ authorizedOperations = -2147483648 ifFalse: [ self refuse: 'authorizedOperations' version: version ] ].
	self writeTagsOn: aWriter version: version
]
