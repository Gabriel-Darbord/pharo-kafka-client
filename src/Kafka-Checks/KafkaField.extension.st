Extension { #name : 'KafkaField' }

{ #category : '*Kafka-Checks' }
KafkaField >> randomFrom: aKafkaRandomValues version: version [
	"nil comes often where it may come."

	^ ((nullableVersions includes: version) and: [ aKafkaRandomValues onceIn: 4 ]) ifFalse: [
		  type randomFrom: aKafkaRandomValues version: version ]
]
