# Security

Without any setting, a client talks to the broker without protection: everybody on the way can
read and change the records.

The settings below are the same for `KafkaProducer`, `KafkaConsumer` and
`KafkaAdministration`. Set them before the first use.

## TLS

Load the group `TLS` of the baseline. It uses OpenSSL, version 3 or 1.1, which has to be on the
computer.

```
producer := KafkaProducer on: 'kafka.example.org:9093'.
producer settings useTLS.
```

The client then accepts a broker whose certificate comes from an authority that the system
trusts, is valid today, and names the host that the client connects to.

| Message to `settings useTLS` | Meaning |
| --- | --- |
| `certificateAuthoritiesFile: 'ca.pem'` | trust the authorities of this file, and no others |
| `serverName: 'kafka'` | the name to expect, when the broker is reached by another one |
| `certificateFile: 'client.pem' keyFile: 'client.key'` | show this certificate to a broker that asks for one. `password:` can follow, for a protected key |
| `acceptAnyServerCertificate` | check nothing. Anybody can then pretend to be the broker |

All files are PEM. A key store of Java can be changed to PEM with `openssl pkcs12`.

What is refused signals a `KafkaTLSError`, which is not tried again. TLS 1.2 is the oldest
version that is spoken, with the ciphers that HTTP/2 allows.

## Passwords

```
producer settings authentication:
	(KafkaScramAuthentication sha512User: 'ana' password: password).
```

| Class | Mechanism of the broker |
| --- | --- |
| `KafkaScramAuthentication sha256User:password:` | `SCRAM-SHA-256` |
| `KafkaScramAuthentication sha512User:password:` | `SCRAM-SHA-512` |
| `KafkaPlainAuthentication user:password:` | `PLAIN` |

- **SCRAM** never sends the password, and checks that the broker knows it too. It still does
  not hide the records. Use it with TLS.
- **PLAIN** sends the password as it is. Without TLS, everybody on the way can read it.

A wrong password is a `KafkaServerError` with the name `SASL_AUTHENTICATION_FAILED`.

A broker can ask for the password again after some time (`connections.max.reauth.ms`). The
client opens a new connection before the old one ends, and no record is lost by it.

Kerberos (`GSSAPI`) and `OAUTHBEARER` are not there.

## Passwords in the image

The settings hold the password as long as the client lives, and a saved image holds it too.
Read it from the environment or from a file when the program starts, and not from a method.
