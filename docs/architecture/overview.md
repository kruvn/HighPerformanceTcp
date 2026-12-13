# Architecture Overview

## Core Concept

HighPerformanceTcp is a reusable TCP transport engine
designed to support multiple protocol implementations.

One transport engine serves multiple TCP endpoints.
Each endpoint uses its own protocol handler.

## Components

- TcpServerHostedService — server lifecycle management.
- TcpServer — manages registered endpoints.
- TcpEndpoint — manages a listening socket.
- ConnectionManager — tracks active connections.
- TcpConnection — manages an individual connection.
- TcpConnectionContext — exposes connection information and data streams.
- ITcpConnectionHandler — defines protocol handling.

## Data Flow

1. TCP Engine accepts a connection.
2. Connection resources and bidirectional pipes are created.
3. The protocol handler receives TcpConnectionContext.
4. The handler reads incoming data through PipeReader.
5. The handler writes responses through PipeWriter.
6. TCP Engine transfers data between pipes and the socket.
7. Connection resources are released on termination.

## Key Decisions

- One Hosted Service manages multiple endpoints.
- Socket API is used for TCP transport.
- System.IO.Pipelines provides bidirectional buffering.
- Protocol handlers are independent of transport implementation.
- Handler instances are shared per endpoint and must be thread-safe.
- Message framing belongs to the protocol handler.
- Buffering must be bounded.
- Default initial read size: 1024 bytes.
- Default idle timeout: 5 minutes.

## Future Scope

Message broker integration, database persistence,
OpenTelemetry, Prometheus and Grafana are planned
for subsequent development stages.