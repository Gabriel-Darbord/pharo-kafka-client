"
I am the part DescribedGroup of KafkaConsumerGroupDescribeResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ConsumerGroupDescribeResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerGroupDescribeResponseDescribedGroup',
	#superclass : 'KafkaStruct',
	#instVars : [
		'errorCode',
		'errorMessage',
		'groupId',
		'groupState',
		'groupEpoch',
		'assignmentEpoch',
		'assignorName',
		'members',
		'authorizedOperations'
	],
	#category : 'Kafka-Messages-ConsumerGroupDescribe',
	#package : 'Kafka-Messages',
	#tag : 'ConsumerGroupDescribe'
}

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> assignmentEpoch [
	"The assignment epoch."

	^ assignmentEpoch
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> assignmentEpoch: anObject [

	assignmentEpoch := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> assignorName [
	"The selected assignor."

	^ assignorName
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> assignorName: anObject [

	assignorName := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> authorizedOperations [
	"32-bit bitfield to represent authorized operations for this group."

	^ authorizedOperations
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> authorizedOperations: anObject [

	authorizedOperations := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> errorCode [
	"The describe error, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> errorMessage [
	"The top-level error message, or null if there was no error."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> groupEpoch [
	"The group epoch."

	^ groupEpoch
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> groupEpoch: anObject [

	groupEpoch := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> groupId [
	"The group ID string."

	^ groupId
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> groupId: anObject [

	groupId := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> groupState [
	"The group state string, or the empty string."

	^ groupState
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> groupState: anObject [

	groupState := anObject
]

{ #category : 'initialization' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> initialize [

	super initialize.
	errorCode := 0.
	groupId := ''.
	groupState := ''.
	groupEpoch := 0.
	assignmentEpoch := 0.
	assignorName := ''.
	members := #(  ).
	authorizedOperations := -2147483648
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> members [
	"The members."

	^ members
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> members: anObject [

	members := anObject
]

{ #category : 'reading' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> readFrom: aReader version: version [

	errorCode := aReader int16.
	errorMessage := aReader nullableString.
	groupId := aReader string.
	groupState := aReader string.
	groupEpoch := aReader int32.
	assignmentEpoch := aReader int32.
	assignorName := aReader string.
	members := aReader arrayOf: [ KafkaConsumerGroupDescribeResponseMember readFrom: aReader version: version ].
	authorizedOperations := aReader int32.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaConsumerGroupDescribeResponseDescribedGroup >> writeOn: aWriter version: version [

	aWriter int16: errorCode.
	aWriter nullableString: errorMessage.
	aWriter string: groupId.
	aWriter string: groupState.
	aWriter int32: groupEpoch.
	aWriter int32: assignmentEpoch.
	aWriter string: assignorName.
	aWriter array: members do: [ :each | each writeOn: aWriter version: version ].
	aWriter int32: authorizedOperations.
	self writeTagsOn: aWriter version: version
]
