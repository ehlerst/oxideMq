---
title: oxideMq - High-Performance Kafka Protocol Implementation
layout: default
---

<div class="hero">
  <div class="container">
    <div class="row align-items-center">
      <div class="col-md-6">
        <h1>oxideMq</h1>
        <p>A high-performance, Rust-based message broker that implements the complete Apache Kafka protocol with full support for all critical APIs.</p>
        <a href="#features" class="btn btn-primary">Learn More</a>
      </div>
      <div class="col-md-6 text-center">
        <img src="architecture.svg" alt="oxideMq Architecture" class="img-fluid">
      </div>
    </div>
  </div>
</div>

<section id="features">
  <div class="container">
    <div class="row">
      <div class="col-12 text-center mb-5">
        <h2>Core Features</h2>
      </div>
    </div>
    <div class="row">
      <div class="col-md-4 mb-4">
        <div class="card">
          <div class="card-body text-center">
            <i class="fas fa-plug fa-3x mb-3"></i>
            <h5 class="card-title">Kafka Protocol Compliance</h5>
            <p class="card-text">Full implementation of Kafka wire protocol with all standard API keys for complete compatibility.</p>
          </div>
        </div>
      </div>
      <div class="col-md-4 mb-4">
        <div class="card">
          <div class="card-body text-center">
            <i class="fas fa-bolt fa-3x mb-3"></i>
            <h5 class="card-title">Rust Performance</h5>
            <p class="card-text">Built in Rust for zero-cost abstractions, memory safety, and high-performance operations.</p>
          </div>
        </div>
      </div>
      <div class="col-md-4 mb-4">
        <div class="card">
          <div class="card-body text-center">
            <i class="fas fa-shield-alt fa-3x mb-3"></i>
            <h5 class="card-title">Production Ready</h5>
            <p class="card-text">Designed for production use with robust error handling and scalability.</p>
          </div>
        </div>
      </div>
    </div>
  </div>
</section>

<section id="api-status">
  <div class="container">
    <div class="row">
      <div class="col-12 text-center mb-5">
        <h2>Kafka API Implementation Status</h2>
      </div>
    </div>
    <div class="row">
      <div class="col-md-3 mb-4">
        <div class="card text-center">
          <div class="card-body">
            <h5 class="card-title">LeaderAndIsr (API 4)</h5>
            <p>Partition leadership assignment management</p>
            <span class="badge bg-success">Complete</span>
          </div>
        </div>
      </div>
      <div class="col-md-3 mb-4">
        <div class="card text-center">
          <div class="card-body">
            <h5 class="card-title">StopReplica (API 5)</h5>
            <p>Replica stopping operations</p>
            <span class="badge bg-success">Complete</span>
          </div>
        </div>
      </div>
      <div class="col-md-3 mb-4">
        <div class="card text-center">
          <div class="card-body">
            <h5 class="card-title">UpdateMetadata (API 6)</h5>
            <p>Cluster metadata updates</p>
            <span class="badge bg-success">Complete</span>
          </div>
        </div>
      </div>
      <div class="col-md-3 mb-4">
        <div class="card text-center">
          <div class="card-body">
            <h5 class="card-title">ControlledShutdown (API 7)</h5>
            <p>Graceful broker shutdown operations</p>
            <span class="badge bg-success">Complete</span>
          </div>
        </div>
      </div>
    </div>
  </div>
</section>

<section id="documentation">
  <div class="container">
    <div class="row">
      <div class="col-12 text-center mb-5">
        <h2>Documentation & Resources</h2>
      </div>
    </div>
    <div class="row">
      <div class="col-md-4 mb-4">
        <div class="card">
          <div class="card-body">
            <h5 class="card-title">Getting Started</h5>
            <p>Installation and basic usage guide</p>
            <a href="docs/README.md" class="btn btn-outline-primary">Read Guide</a>
          </div>
        </div>
      </div>
      <div class="col-md-4 mb-4">
        <div class="card">
          <div class="card-body">
            <h5 class="card-title">Technical Docs</h5>
            <p>Detailed API specifications and architecture</p>
            <a href="docs/technical.md" class="btn btn-outline-primary">View Docs</a>
          </div>
        </div>
      </div>
      <div class="col-md-4 mb-4">
        <div class="card">
          <div class="card-body">
            <h5 class="card-title">API Reference</h5>
            <p>Complete reference for all implemented APIs</p>
            <a href="docs/api-status.md" class="btn btn-outline-primary">API Docs</a>
          </div>
        </div>
      </div>
    </div>
  </div>
</section>