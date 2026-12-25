"
I check the topics and the groups that a KafkaAdministration sees, with a KafkaFakeBroker.
"
Class {
	#name : 'KafkaAdministrationTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'administration'
	],
	#category : 'Kafka-Tests-Administration',
	#package : 'Kafka-Tests',
	#tag : 'Administration'
}

{ #category : 'private' }
KafkaAdministrationTest >> answerOffsets: associations end: anInteger [
	"Committed offsets, by partition. Every partition ends at the same offset."

	broker
		on: KafkaOffsetFetchRequest
		do: [ :request |
				KafkaOffsetFetchResponse new
					groups: { (KafkaOffsetFetchResponseGroup new
							 groupId: request groups first groupId;
							 topics: (associations collect: [ :each |
											  KafkaOffsetFetchResponseTopics new
												  topicId: (broker idOf: each key key);
												  partitions: { (KafkaOffsetFetchResponsePartitions new
														   partitionIndex: each key value;
														   committedOffset: each value;
														   yourself) };
												  yourself ]);
							 yourself) };
					yourself ];
		on: KafkaListOffsetsRequest
		do: [ :request |
				KafkaListOffsetsResponse new
					topics: (request topics collect: [ :topic |
									 KafkaListOffsetsResponseTopic new
										 name: topic name;
										 partitions: (topic partitions collect: [ :each |
														  KafkaListOffsetsResponsePartition new
															  partitionIndex: each partitionIndex;
															  offset: anInteger;
															  yourself ]);
										 yourself ]);
					yourself ]
]

{ #category : 'private' }
KafkaAdministrationTest >> answerToCreate: errorCode text: aStringOrNil [

	broker
		on: KafkaCreateTopicsRequest
		do: [ :request |
				KafkaCreateTopicsResponse new
					topics: { (KafkaCreateTopicsResponseCreatableTopicResult new
							 name: request topics first name;
							 errorCode: errorCode;
							 errorMessage: aStringOrNil;
							 yourself) };
					yourself ]
]

{ #category : 'private' }
KafkaAdministrationTest >> answerToDescribe: aGroup [
	"The name is that of the question."

	broker
		on: KafkaConsumerGroupDescribeRequest
		do: [ :request |
				aGroup groupId: request groupIds first.
				KafkaConsumerGroupDescribeResponse new
					groups: { aGroup };
					yourself ]
]

{ #category : 'private' }
KafkaAdministrationTest >> answerToDescribeClassic: aGroup [
	"For the new protocol there is no such group."

	self answerToDescribe: (KafkaConsumerGroupDescribeResponseDescribedGroup new
			 errorCode: 69;
			 yourself).
	broker
		on: KafkaDescribeGroupsRequest
		do: [
				KafkaDescribeGroupsResponse new
					groups: { aGroup };
					yourself ]
]

{ #category : 'private' }
KafkaAdministrationTest >> memberWith: indexes of: aTopicName [

	^ KafkaConsumerGroupDescribeResponseMember new
		  memberId: 'm1';
		  clientId: 'shop';
		  clientHost: '/10.0.0.1';
		  assignment: (KafkaConsumerGroupDescribeResponseAssignment new
				   topicPartitions: { (KafkaConsumerGroupDescribeResponseTopicPartitions new
						    topicName: aTopicName;
						    partitions: indexes;
						    yourself) };
				   yourself);
		  yourself
]

{ #category : 'running' }
KafkaAdministrationTest >> setUp [

	super setUp.
	broker
		leadTopics: #( 'b' 'a' ) partitions: 2;
		beCoordinator.
	administration := KafkaAdministration on: broker address
]

{ #category : 'running' }
KafkaAdministrationTest >> tearDown [

	administration ifNotNil: [ administration close ].
	super tearDown
]

{ #category : 'tests - groups' }
KafkaAdministrationTest >> testClassicGroup [
	"The members say in bytes of their own which partitions they have."

	| group writer |
	writer := KafkaWriter new.
	writer int16: 1.
	(KafkaConsumerProtocolAssignment new
		 assignedPartitions: { (KafkaConsumerProtocolAssignmentTopicPartition new
				  topic: 'a';
				  partitions: #( 0 1 );
				  yourself) };
		 yourself) writeOn: writer version: 1.
	self answerToDescribeClassic: (KafkaDescribeGroupsResponseDescribedGroup new
			 groupId: 'g';
			 groupState: 'Stable';
			 members: { (KafkaDescribeGroupsResponseDescribedGroupMember new
					  clientHost: '/10.0.0.1';
					  memberAssignment: writer contents;
					  yourself) };
			 yourself).
	group := administration groupNamed: 'g'.
	self assert: group type equals: 'classic'.
	self assert: group members first partitions equals: {
			('a' -> 0).
			('a' -> 1) }
]

{ #category : 'tests - topics' }
KafkaAdministrationTest >> testCreateTopic [

	| asked |
	self answerToCreate: 0 text: nil.
	self
		assert: (administration
				 createTopic: 'a'
				 partitions: 2
				 replicas: 1
				 settings: { ('retention.ms' -> 1000) } asDictionary) name
		equals: 'a'.
	asked := (broker requestsOf: KafkaCreateTopicsRequest) first topics first.
	self assert: asked numPartitions equals: 2.
	self assert: asked replicationFactor equals: 1.
	self assert: asked configs first name equals: 'retention.ms'.
	self assert: asked configs first value equals: '1000'
]

{ #category : 'tests - topics' }
KafkaAdministrationTest >> testCreateTopicThatExists [

	self answerToCreate: 36 text: 'Topic ''a'' already exists.'.
	self
		should: [ administration createTopic: 'a' ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'TOPIC_ALREADY_EXISTS: Topic ''a'' already exists.'
		description: 'The broker says why'
]

{ #category : 'tests - topics' }
KafkaAdministrationTest >> testCreateTopicWaitsUntilItIsKnown [

	| count |
	count := 0.
	self answerToCreate: 0 text: nil.
	broker
		on: KafkaMetadataRequest
		do: [
				count := count + 1.
				broker
					metadataOf: (count < 3
							 ifTrue: [ #(  ) ]
							 ifFalse: [ #( 'new' ) ])
					partitions: 1 ].
	self assert: (administration createTopic: 'new') name equals: 'new'.
	self assert: count equals: 3
]

{ #category : 'tests - groups' }
KafkaAdministrationTest >> testDeleteGroupWithMembers [

	broker
		on: KafkaDeleteGroupsRequest
		do: [
				KafkaDeleteGroupsResponse new
					results: { (KafkaDeleteGroupsResponseDeletableGroupResult new
							 groupId: 'g';
							 errorCode: 68;
							 yourself) };
					yourself ].
	self
		should: [ administration deleteGroup: 'g' ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'NON_EMPTY_GROUP'
		description: 'The error has its name'
]

{ #category : 'tests - topics' }
KafkaAdministrationTest >> testDeleteTopic [

	broker
		on: KafkaDeleteTopicsRequest
		do: [ :request |
				KafkaDeleteTopicsResponse new
					responses: { (KafkaDeleteTopicsResponseDeletableTopicResult new
							 name: request topics first name;
							 errorCode: (request topics first name = 'a'
									  ifTrue: [ 0 ]
									  ifFalse: [ 3 ]);
							 yourself) };
					yourself ].
	administration deleteTopic: 'a'.
	self should: [ administration deleteTopic: 'c' ] raise: KafkaServerError
]

{ #category : 'tests - groups' }
KafkaAdministrationTest >> testGroup [
	"One partition is read, with a delay. One belongs to a member that has committed nothing."

	| group |
	self answerToDescribe: (KafkaConsumerGroupDescribeResponseDescribedGroup new
			 groupState: 'Stable';
			 members: { (self memberWith: #( 1 ) of: 'a') };
			 yourself).
	self answerOffsets: { ('b' -> 0 -> 7) } end: 10.
	group := administration groupNamed: 'g'.
	self assert: group type equals: 'consumer'.
	self assert: group members first host equals: '10.0.0.1'.
	self assert: group places size equals: 2.
	self assert: group places first partition equals: 'a' -> 1.
	self assert: group places first delay isNil.
	self assert: group places first member identicalTo: group members first.
	self assert: group places last delay equals: 3.
	self assert: group places last member isNil.
	self assert: group delay equals: 3
]

{ #category : 'tests - groups' }
KafkaAdministrationTest >> testGroupThatDoesNotExist [
	"Old brokers call it dead."

	self answerToDescribeClassic: (KafkaDescribeGroupsResponseDescribedGroup new
			 groupState: 'Dead';
			 yourself).
	self
		should: [ administration groupNamed: 'g' ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'GROUP_ID_NOT_FOUND'
		description: 'The error has its name'
]

{ #category : 'tests - groups' }
KafkaAdministrationTest >> testGroups [

	broker
		on: KafkaListGroupsRequest
		do: [
				KafkaListGroupsResponse new
					groups: (#( 'z' 'y' ) collect: [ :each |
									 KafkaListGroupsResponseListedGroup new
										 groupId: each;
										 groupState: 'Empty';
										 groupType: 'consumer';
										 yourself ]);
					yourself ].
	self
		assert: (administration groups
				 collect: [ :each |
						 {
							 each name.
							 each type.
							 each state } ]
				 as: Array)
		equals: #( #( 'y' 'consumer' 'Empty' ) #( 'z' 'consumer' 'Empty' ) )
]

{ #category : 'tests - topics' }
KafkaAdministrationTest >> testTopicNamed [

	self assert: (administration topicNamed: 'a') partitions size equals: 2.
	self assert: (broker requestsOf: KafkaMetadataRequest) last topics first name equals: 'a'
]

{ #category : 'tests - groups' }
KafkaAdministrationTest >> testTopicOfAGroupThatWasDeleted [

	self answerToDescribe: KafkaConsumerGroupDescribeResponseDescribedGroup new.
	self answerOffsets: { ('gone' -> 0 -> 7) } end: 10.
	self assertEmpty: (administration groupNamed: 'g') places
]

{ #category : 'tests - topics' }
KafkaAdministrationTest >> testTopicThatDoesNotExist [
	"It is told at once: nobody waits for a topic here."

	self
		should: [ administration topicNamed: 'c' ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'UNKNOWN_TOPIC_OR_PARTITION'
		description: 'The error has its name'.
	self assert: (broker requestsOf: KafkaMetadataRequest) size equals: 1
]

{ #category : 'tests - topics' }
KafkaAdministrationTest >> testTopics [

	self assert: (administration topics collect: [ :each | each name ]) equals: #( 'a' 'b' ).
	self assert: (broker requestsOf: KafkaMetadataRequest) last topics isNil
]

{ #category : 'tests - topics' }
KafkaAdministrationTest >> testTopicsOfApacheKafka [
	"They are only seen by who asks for all."

	broker
		on: KafkaMetadataRequest
		do: [
				| response |
				response := broker metadataOf: #( '__consumer_offsets' 'a' ) partitions: 1.
				response topics first isInternal: true.
				response ].
	self assert: (administration topics collect: [ :each | each name ]) equals: #( 'a' ).
	self assert: (administration allTopics collect: [ :each | each name ]) equals: #( '__consumer_offsets' 'a' )
]
