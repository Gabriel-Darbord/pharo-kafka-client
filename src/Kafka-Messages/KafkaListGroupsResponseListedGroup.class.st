"
I am the part ListedGroup of KafkaListGroupsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ListGroupsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaListGroupsResponseListedGroup',
	#superclass : 'KafkaStruct',
	#instVars : [
		'groupId',
		'protocolType',
		'groupState',
		'groupType'
	],
	#category : 'Kafka-Messages-ListGroups',
	#package : 'Kafka-Messages',
	#tag : 'ListGroups'
}

{ #category : 'accessing' }
KafkaListGroupsResponseListedGroup >> groupId [
	"The group ID."

	^ groupId
]

{ #category : 'accessing' }
KafkaListGroupsResponseListedGroup >> groupId: anObject [

	groupId := anObject
]

{ #category : 'accessing' }
KafkaListGroupsResponseListedGroup >> groupState [
	"The group state name."

	^ groupState
]

{ #category : 'accessing' }
KafkaListGroupsResponseListedGroup >> groupState: anObject [

	groupState := anObject
]

{ #category : 'accessing' }
KafkaListGroupsResponseListedGroup >> groupType [
	"The group type name."

	^ groupType
]

{ #category : 'accessing' }
KafkaListGroupsResponseListedGroup >> groupType: anObject [

	groupType := anObject
]

{ #category : 'initialization' }
KafkaListGroupsResponseListedGroup >> initialize [

	super initialize.
	groupId := ''.
	protocolType := ''.
	groupState := ''.
	groupType := ''
]

{ #category : 'accessing' }
KafkaListGroupsResponseListedGroup >> protocolType [
	"The group protocol type."

	^ protocolType
]

{ #category : 'accessing' }
KafkaListGroupsResponseListedGroup >> protocolType: anObject [

	protocolType := anObject
]

{ #category : 'reading' }
KafkaListGroupsResponseListedGroup >> readFrom: aReader version: version [

	groupId := aReader string.
	protocolType := aReader string.
	version >= 4 ifTrue: [ groupState := aReader string ].
	version >= 5 ifTrue: [ groupType := aReader string ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaListGroupsResponseListedGroup >> writeOn: aWriter version: version [

	aWriter string: groupId.
	aWriter string: protocolType.
	version >= 4 ifTrue: [ aWriter string: groupState ].
	version >= 5 ifTrue: [ aWriter string: groupType ].
	self writeTagsOn: aWriter version: version
]
