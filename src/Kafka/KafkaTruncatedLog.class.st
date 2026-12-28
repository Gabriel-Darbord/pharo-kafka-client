"
A consumer is at a place that its partition does not have any more. A broker became the leader without all the records, and the last ones are lost. New records have their offsets now. See KafkaConsumer>>#startsAt:, which has to be #error for me to be signaled.

```
[ consumer next ] on: KafkaTruncatedLog do: [ :error |
	error offsets keysAndValuesDo: [ :partition :offset |
		offset ifNotNil: [ consumer seek: offset partition: partition value of: partition key ] ] ]
```

- offsets: from the partition, as 'greetings' -> 0, to the first offset where the log is not the one that the consumer has read. It is nil when the broker does not know.
"
Class {
	#name : 'KafkaTruncatedLog',
	#superclass : 'KafkaNoPlace',
	#instVars : [
		'offsets'
	],
	#category : 'Kafka-Errors',
	#package : 'Kafka',
	#tag : 'Errors'
}

{ #category : 'signaling' }
KafkaTruncatedLog class >> signalFor: cuts [
	"From a KafkaConsumerPartition to the offset where its log was cut, or to nil."

	^ self new
		  setOffsets: (cuts associations collect: [ :each | each key key -> each value ] as: Dictionary);
		  signal: (String streamContents: [ :stream |
						   cuts associations
							   do: [ :each |
									   stream << 'The log of ' << each key placeName << ' was cut'.
									   each value ifNotNil: [ :offset | stream << ' at ' << offset asString ].
									   stream << ', and the consumer is at ' << each key position asString ]
							   separatedBy: [ stream << '. ' ] ])
]

{ #category : 'accessing' }
KafkaTruncatedLog >> offsets [

	^ offsets
]

{ #category : 'initialization' }
KafkaTruncatedLog >> setOffsets: aDictionary [

	offsets := aDictionary
]
