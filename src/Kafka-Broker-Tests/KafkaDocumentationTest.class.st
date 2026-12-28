"
I run the examples in the README and in the pages of docs.

The blocks of a page that are marked smalltalk run one after the other, and share their variables. A block that loads a project is left out. Where a page shows a result, as in

	3 + 4. ""=> 7""

I compare it with the printed value.

The pages say 'localhost:9092' and 'localhost:8081'. I put the addresses of the KafkaTestBroker and of the KafkaTestRegistry in their place.
"
Class {
	#name : 'KafkaDocumentationTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Broker-Tests-Documentation',
	#package : 'Kafka-Broker-Tests',
	#tag : 'Documentation'
}

{ #category : 'accessing' }
KafkaDocumentationTest class >> resources [

	^ {
		  KafkaTestBroker.
		  KafkaTestRegistry }
]

{ #category : 'accessing' }
KafkaDocumentationTest >> defaultTimeLimit [

	^ 5 minutes
]

{ #category : 'helpers' }
KafkaDocumentationTest >> examplesIn: aFileReference [

	| parts |
	parts := aFileReference contents withInternalLineEndings splitOn: '```'.
	^ (parts select: [ :each | each beginsWith: 'smalltalk' ])
		  reject: [ :each | each includesSubstring: 'Metacello' ]
		  thenCollect: [ :each | each withoutPrefix: 'smalltalk' ]
]

{ #category : 'helpers' }
KafkaDocumentationTest >> pages [

	^ (KafkaRepository fileAt: #( 'docs' )) files asArray copyWith: (KafkaRepository fileAt: #( 'README.md' ))
]

{ #category : 'helpers' }
KafkaDocumentationTest >> resultsIn: aFileReference [
	"Answer an association for each result in the page: what it shows, and what the example gives."

	| code |
	code := String streamContents: [ :stream | stream << '.' << String cr << (String cr join: (self examplesIn: aFileReference)) ].
	code := code copyReplaceAll: 'localhost:9092' with: KafkaTestBroker current address.
	code := code copyReplaceAll: 'localhost:8081' with: KafkaTestRegistry current address.
	^ [ self class compiler evaluate: (self scriptFor: code) ]
		  on: Error
		  do: [ :error |
				  self fail: ('{1}: {2}' format: {
							   aFileReference basename.
							   error description }) ]
]

{ #category : 'helpers' }
KafkaDocumentationTest >> scriptFor: aString [
	"The code before a result becomes a block. Its value is that of the last expression in it."

	| parts |
	parts := aString splitOn: '"=> '.
	^ String streamContents: [ :out |
			  out
				  nextPutAll: '| results ';
				  nextPutAll: (' ' join: (self variablesIn: aString));
				  nextPutAll: ' | results := OrderedCollection new. '.
			  parts allButLast doWithIndex: [ :code :index |
					  out
						  nextPutAll: 'results add: [ ';
						  nextPutAll: (index = 1
								   ifTrue: [ code ]
								   ifFalse: [ code copyAfter: $" ]);
						  nextPutAll: ' ] value printString -> ';
						  print: ((parts at: index + 1) copyUpTo: $");
						  nextPutAll: '. ' ].
			  out
				  nextPutAll: (parts size = 1
						   ifTrue: [ aString ]
						   ifFalse: [ parts last copyAfter: $" ]);
				  nextPutAll: '. results' ]
]

{ #category : 'tests' }
KafkaDocumentationTest >> testEachPageHasExamplesThatRun [

	| count |
	count := 0.
	self pages do: [ :page |
			(self resultsIn: page) do: [ :each |
					count := count + 1.
					self assert: each value equals: each key ] ].
	self assert: count > 10
]

{ #category : 'helpers' }
KafkaDocumentationTest >> variablesIn: aString [

	^ ('\w+ \:=' asRegex matchesIn: aString) collect: [ :each | each copyUpTo: Character space ] as: Set
]
