# Technical Notes

Public collection of engineering notes, architecture guides, and practical reference patterns.

## Topics

### AI Workflows & Engineering Templates
- **[Living Visual HTML Reports & Communicate Agent Guide](ai-workflows/visual-reports-and-communicate.md)** — Portable, work-ready rules for creating appendable, self-contained visual HTML reports (with inline SVG architecture diagrams and a local-only `127.0.0.1:8765` server) plus the two-layer outbound Communicate agent (`Proposal`, `Pro Tip`, `Questions`, `FYI`).

### Distributed Systems & Messaging
- **[Kafka 4.x Delivery Semantics & Spring Boot + Apache Camel Guide](kafka/delivery-semantics-and-spring-boot-camel.md)** — Modern Kafka client delivery guarantees (at-least-once, at-most-once, EOS, KIP-848, KIP-890, KIP-932 Share Groups), Spring Boot + `camel-kafka` "never miss, never replay" patterns, and transient vs. non-transient error handling with consumer circuit breakers, Kubernetes health probes, and Dynatrace alerting.
