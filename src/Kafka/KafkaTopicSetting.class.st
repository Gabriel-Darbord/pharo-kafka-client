"
I am one setting of a topic, as a broker described it.

```
setting := (administration settingsOf: 'greetings') at: 'retention.ms'.
setting value. ""'604800000'""
setting isOfTopic. ""false until the topic has a value of its own""
```

- name: that of Apache Kafka, as 'cleanup.policy';
- value: a string, or nil when there is none, or when the broker does not tell it because it is secret;
- source: #topic when the topic has the value itself, #broker when it comes from the settings of the brokers, #default when nobody said anything, #other for what I do not know;
- documentation: what Apache Kafka says about the setting, or nil.
"
Class {
	#name : 'KafkaTopicSetting',
	#superclass : 'Object',
	#instVars : [
		'name',
		'value',
		'source',
		'documentation'
	],
	#category : 'Kafka-Administration',
	#package : 'Kafka',
	#tag : 'Administration'
}

{ #category : 'instance creation' }
KafkaTopicSetting class >> from: aDescribeConfigsResponseResourceResult [

	^ self new readFrom: aDescribeConfigsResponseResourceResult
]

{ #category : 'accessing' }
KafkaTopicSetting >> documentation [

	^ documentation
]

{ #category : 'testing' }
KafkaTopicSetting >> isOfTopic [
	"Whether the topic has a value of its own."

	^ source = #topic
]

{ #category : 'accessing' }
KafkaTopicSetting >> name [

	^ name
]

{ #category : 'printing' }
KafkaTopicSetting >> printOn: aStream [

	aStream
		nextPutAll: 'setting ';
		nextPutAll: name;
		nextPutAll: ' = ';
		print: value
]

{ #category : 'initialization' }
KafkaTopicSetting >> readFrom: aDescribeConfigsResponseResourceResult [

	name := aDescribeConfigsResponseResourceResult name.
	value := aDescribeConfigsResponseResourceResult value.
	documentation := aDescribeConfigsResponseResourceResult documentation.
	source := #( #topic #broker #broker #broker #default )
		          at: aDescribeConfigsResponseResourceResult configSource
		          ifAbsent: [ #other ]
]

{ #category : 'accessing' }
KafkaTopicSetting >> source [

	^ source
]

{ #category : 'accessing' }
KafkaTopicSetting >> value [

	^ value
]
