# HighPerformanceTcp

High-performance asynchronous TCP server library for .NET 10.

## Overview

A reusable TCP transport engine designed to handle a large number of
concurrent connections with continuous data exchange.

The library provides a shared transport infrastructure with
pluggable protocol handlers.

## Goals

- High-performance asynchronous TCP communication.
- Efficient connection and memory management.
- Multiple TCP endpoints.
- Extensible protocol handling.
- Configurable connection limits and idle timeouts.
- Graceful shutdown and fault isolation.
- Minimal allocations and predictable resource usage.

## Planned Features

- Protocol handler architecture.
- Advanced buffering with System.IO.Pipelines.
- Load testing and benchmarking.
- OpenTelemetry metrics.
- Prometheus and Grafana integration.
- Message broker integration.

## Technology Stack

- .NET 10
- C# 14
- System.Net.Sockets
- System.IO.Pipelines
- Microsoft.Extensions.Hosting
- Microsoft.Extensions.DependencyInjection

## Project Status

Early development.