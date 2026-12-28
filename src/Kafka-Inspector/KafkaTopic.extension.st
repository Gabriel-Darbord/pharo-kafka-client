Extension { #name : 'KafkaTopic' }

{ #category : '*Kafka-Inspector' }
KafkaTopic >> inspectionPartitions: aBuilder [

	<inspectorPresentationOrder: 1 title: 'Partitions'>
	^ aBuilder newTable
		  addColumn: (SpStringTableColumn title: 'Number' evaluated: [ :each | each index asString ]);
		  addColumn: (SpStringTableColumn title: 'Leader' evaluated: [ :each | each leader asString ]);
		  addColumn:
			  (SpStringTableColumn title: 'Copies' evaluated: [ :each | ' ' join: (each replicas collect: [ :id | id asString ]) ]);
		  addColumn: (SpStringTableColumn
				   title: 'Complete copies'
				   evaluated: [ :each | ' ' join: (each inSyncReplicas collect: [ :id | id asString ]) ]);
		  items: self partitions;
		  yourself
]

{ #category : '*Kafka-Inspector' }
KafkaTopic >> inspectionRecords: aBuilder [
	"The newest first."

	<inspectorPresentationOrder: 0 title: 'Last records'>
	^ aBuilder newTable
		  beResizable;
		  addColumn: ((SpStringTableColumn title: 'Time' evaluated: [ :each | each inspectorTime ]) width: 160);
		  addColumn:
			  ((SpStringTableColumn title: 'Place' evaluated: [ :each | each partition asString , ':' , each offset asString ]) width: 90);
		  addColumn: ((SpStringTableColumn title: 'Key' evaluated: [ :each | each inspectorKey ]) width: 120);
		  addColumn: (SpStringTableColumn title: 'Value' evaluated: [ :each | each inspectorValue ]);
		  items: (self lastRecords: 100) reversed;
		  yourself
]

{ #category : '*Kafka-Inspector' }
KafkaTopic >> inspectionRecordsContext: aContext [
	"Only an administration can read them."

	aContext active: administration isNotNil
]

{ #category : '*Kafka-Inspector' }
KafkaTopic >> inspectionSettings: aBuilder [

	<inspectorPresentationOrder: 2 title: 'Settings'>
	^ aBuilder newTable
		  beResizable;
		  addColumn: ((SpStringTableColumn title: 'Name' evaluated: [ :each | each name ]) beSortable; yourself);
		  addColumn: (SpStringTableColumn title: 'Value' evaluated: [ :each | each value ifNil: [ '' ] ]);
		  addColumn: ((SpStringTableColumn title: 'From' evaluated: [ :each | each source ]) beSortable; yourself);
		  items: (self settings values sorted: #name ascending);
		  yourself
]

{ #category : '*Kafka-Inspector' }
KafkaTopic >> inspectionSettingsContext: aContext [
	"Only an administration can read them."

	aContext active: administration isNotNil
]
