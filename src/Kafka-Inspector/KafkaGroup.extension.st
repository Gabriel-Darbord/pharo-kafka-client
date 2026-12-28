Extension { #name : 'KafkaGroup' }

{ #category : '*Kafka-Inspector' }
KafkaGroup >> inspectionMembers: aBuilder [

	<inspectorPresentationOrder: 1 title: 'Members'>
	^ aBuilder newTable
		  addColumn: (SpStringTableColumn title: 'Client' evaluated: [ :each | each clientId ]);
		  addColumn: (SpStringTableColumn title: 'Instance' evaluated: [ :each | each instanceId ifNil: [ '' ] ]);
		  addColumn: (SpStringTableColumn title: 'Host' evaluated: [ :each | each host ]);
		  addColumn: (SpStringTableColumn title: 'Partitions' evaluated: [ :each | each partitions size asString ]);
		  items: self members;
		  yourself
]

{ #category : '*Kafka-Inspector' }
KafkaGroup >> inspectionPlaces: aBuilder [

	<inspectorPresentationOrder: 0 title: 'Places'>
	^ aBuilder newTable
		  addColumn: (SpStringTableColumn title: 'Topic' evaluated: [ :each | each partition key ]) beSortable;
		  addColumn: (SpStringTableColumn title: 'Partition' evaluated: [ :each | each partition value asString ]);
		  addColumn: (SpStringTableColumn title: 'Next' evaluated: [ :each | (each offset ifNil: [ '-' ]) asString ]);
		  addColumn: (SpStringTableColumn title: 'End' evaluated: [ :each | each end asString ]);
		  addColumn: (SpStringTableColumn title: 'Delay' evaluated: [ :each | (each delay ifNil: [ '-' ]) asString ]);
		  addColumn:
			  (SpStringTableColumn title: 'Member' evaluated: [ :each | each member ifNil: [ '' ] ifNotNil: [ :member | member clientId ] ]);
		  items: self places;
		  yourself
]
