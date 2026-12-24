"
I find the files of the repository that are not Pharo code: the descriptions of Apache Kafka, the documentation, and what the checks need.

```
(KafkaRepository fileAt: #( 'protocol' 'errors.json' )) contents
```
"
Class {
	#name : 'KafkaRepository',
	#superclass : 'Object',
	#category : 'Kafka-Generator-Descriptions',
	#package : 'Kafka-Generator',
	#tag : 'Descriptions'
}

{ #category : 'accessing' }
KafkaRepository class >> directory [
	"Loading keeps no file of the repository but the packages, so I look for the directory they come from: the clone when Iceberg has one, else the directory that Metacello loaded."

	| registration description |
	(IceRepository registeredRepositoryIncludingPackage: self package) ifNotNil: [ :repository |
		repository location ifNotNil: [ :location | ^ location ] ].
	registration := MetacelloProjectRegistration
		                registrationForClassNamed: 'BaselineOfKafka'
		                ifAbsent: [ ^ self error: 'Kafka was not loaded with its baseline: where is its repository?' ].
	description := registration repositoryDescriptions first.
	(#( 'tonel' 'filetree' ) includes: (description copyUpTo: $:)) ifFalse: [
		^ self error: ('{1} is no directory' format: { description }) ].
	^ ((description copyAfter: $:) withoutPrefix: '//') asFileReference parent
]

{ #category : 'accessing' }
KafkaRepository class >> fileAt: names [
	"The names lead from the directory of the repository to the file."

	| file |
	file := names inject: self directory into: [ :parent :each | parent / each ].
	file exists ifFalse: [ ^ self error: ('There is no file {1}' format: { file fullName }) ].
	^ file
]
