Extension { #name : 'KafkaAdministration' }

{ #category : '*Kafka-Inspector' }
KafkaAdministration >> inspectionGroups: aBuilder [

	<inspectorPresentationOrder: 1 title: 'Groups'>
	^ aBuilder newTable
		  addColumn: (SpStringTableColumn title: 'Name' evaluated: [ :each | each name ]) beSortable;
		  addColumn: (SpStringTableColumn title: 'State' evaluated: [ :each | each state ]);
		  addColumn: (SpStringTableColumn title: 'Type' evaluated: [ :each | each type ifNil: [ '' ] ]);
		  items: self groups;
		  yourself
]

{ #category : '*Kafka-Inspector' }
KafkaAdministration >> inspectionTopics: aBuilder [

	<inspectorPresentationOrder: 0 title: 'Topics'>
	^ aBuilder newTable
		  addColumn: (SpStringTableColumn title: 'Name' evaluated: [ :each | each name ]) beSortable;
		  addColumn: (SpStringTableColumn title: 'Partitions' evaluated: [ :each | each partitions size asString ]);
		  items: self topics;
		  yourself
]
