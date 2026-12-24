"
I carry the bytes of a connection over TCP.

```
transport := KafkaSocketTransport connectTo: 'localhost' port: 9092 within: 10 seconds.
transport send: bytes count: bytes size within: 10 seconds
```

One process reads from me while others write, one at a time. The virtual machine keeps one wait for each socket, the last one. So a process that waits to write can lose the signal to one that waits to read, and the other way round. For that reason the one that writes tries again every few milliseconds, and wakes the reader each time.

A transport for TLS has the same messages: #send:count:within:, #receiveInto:startingAt:, #waitForInput:, #isOpen and #close.
"
Class {
	#name : 'KafkaSocketTransport',
	#superclass : 'Object',
	#instVars : [
		'socket'
	],
	#category : 'Kafka-Connections',
	#package : 'Kafka',
	#tag : 'Connections'
}

{ #category : 'private' }
KafkaSocketTransport class >> addressOf: hostName within: aDuration [
	"An unknown name can also come back as nil, which fails in Pharo."

	^ [ NetNameResolver addressForName: hostName timeout: (aDuration asSeconds max: 1) ]
		  on: Error
		  do: [ KafkaConnectionError signal: 'No address was found for ' , hostName ]
]

{ #category : 'instance creation' }
KafkaSocketTransport class >> connectTo: hostName port: port within: aDuration [
	"Signals KafkaConnectionError when there is no connection after this time."

	| socket |
	^ [
		  socket := Socket newTCP.
		  socket connectTo: (self addressOf: hostName within: aDuration) port: port waitForConnectionFor: (aDuration asSeconds max: 1).
		  self new socket: socket ]
		  on: Error
		  do: [ :error |
				  socket ifNotNil: [ socket destroy ].
				  KafkaConnectionError signal: ('Cannot connect to {1}:{2}. {3}' format: {
							   hostName.
							   port.
							   error messageText }) ]
]

{ #category : 'accessing' }
KafkaSocketTransport class >> millisecondsBetweenAttempts [

	^ 5
]

{ #category : 'closing' }
KafkaSocketTransport >> close [
	"The processes that wait for the socket go on, and see that it is gone."

	socket destroy
]

{ #category : 'private' }
KafkaSocketTransport >> ifBroken: brokenBlock do: aBlock [
	"Another process can destroy the socket at any moment, which makes its primitives fail."

	^ aBlock
		  on: NetworkError , PrimitiveFailed
		  do: [ brokenBlock value ]
]

{ #category : 'testing' }
KafkaSocketTransport >> isOpen [

	^ socket isConnected
]

{ #category : 'receiving' }
KafkaSocketTransport >> receiveInto: aByteArray startingAt: anInteger [
	"Does not wait. Answers how many bytes came, up to the end of the array."

	^ self ifBroken: [ 0 ] do: [
			  socket dataAvailable
				  ifTrue: [
						  socket
							  primSocket: socket socketHandle
							  receiveDataInto: aByteArray
							  startingAt: anInteger
							  count: aByteArray size - anInteger + 1 ]
				  ifFalse: [ 0 ] ]
]

{ #category : 'sending' }
KafkaSocketTransport >> send: aByteArray count: count within: aDuration [
	"The time begins again each time that the network has taken something."

	| start sent |
	start := Time millisecondClockValue.
	sent := 0.
	[ sent < count ] whileTrue: [
			| size |
			size := self sendNow: aByteArray startingAt: sent + 1 count: count - sent.
			sent := sent + size.
			size > 0
				ifTrue: [ start := Time millisecondClockValue ]
				ifFalse: [
						(Time millisecondsSince: start) > aDuration asMilliSeconds ifTrue: [
							KafkaConnectionError signal: 'The network has taken nothing for ' , aDuration humanReadablePrintString ].
						self waitForRoom ] ]
]

{ #category : 'private' }
KafkaSocketTransport >> sendNow: aByteArray startingAt: anInteger count: count [
	"Does not wait. Answers how many bytes were taken."

	^ self ifBroken: [ self signalClosed ] do: [
			  socket isConnected ifFalse: [ self signalClosed ].
			  socket
				  primSocket: socket socketHandle
				  sendData: aByteArray
				  startIndex: anInteger
				  count: count ]
]

{ #category : 'private' }
KafkaSocketTransport >> signalClosed [

	KafkaConnectionError signal: 'The connection is closed'
]

{ #category : 'initialization' }
KafkaSocketTransport >> socket: aSocket [
	"Small requests go out at once: without the option, the system can hold one back until the other side has confirmed the one before."

	socket := aSocket.
	self ifBroken: [ ] do: [ socket setOption: 'TCP_NODELAY' value: true ]
]

{ #category : 'receiving' }
KafkaSocketTransport >> waitForInput: milliseconds [

	| semaphore |
	semaphore := socket readSemaphore ifNil: [ ^ self ].
	self ifBroken: [ ^ self ] do: [ (socket dataAvailable or: [ socket isConnected not ]) ifTrue: [ ^ self ] ].
	semaphore waitTimeoutMilliseconds: milliseconds
]

{ #category : 'private' }
KafkaSocketTransport >> waitForRoom [
	"See my comment for the reader."

	socket readSemaphore ifNotNil: [ :semaphore | semaphore signal ].
	socket writeSemaphore ifNotNil: [ :semaphore | semaphore waitTimeoutMilliseconds: self class millisecondsBetweenAttempts ]
]
