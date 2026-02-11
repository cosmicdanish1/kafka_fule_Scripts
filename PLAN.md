# Kafka Polling Analyser - Implementation Plan

## Objective
Create a tool to poll and analyze Kafka metrics (lag, throughput, health) across multiple server hops.

## Phase 1: Connectivity & Environment Setup
- [ ] Locate/Provide PEM keys: `ncc-prod-key.pem` and `ncc-prod-services.pem`.
- [ ] Configure SSH access to Bastion Host: `52.89.10.241` (user: `ec2-user`).
- [ ] Configure Nested SSH access to Kafka Host: `10.1.1.244` (user: `ubuntu`).
- [ ] Verify `~/kafka` directory on the target host.

## Phase 2: Server Health Checks
### Host 1: Bastion (52.89.10.241)
- [ ] Check System Load (CPU, RAM).
- [ ] Check Disk Space (especially `/var/log`).
- [ ] Verify outbound connectivity to internal network.

### Host 2: Kafka Server (10.1.1.244)
- [ ] Check JVM/Kafka process status.
- [ ] Monitor Disk I/O and Disk Usage for Kafka data directories.
- [ ] Verify Zookeeper connectivity (if applicable).

## Phase 3: Kafka Polling Logic
- [ ] **Consumer Lag Analysis**: Run `kafka-consumer-groups.sh` to identify slow consumers.
- [ ] **Topic Inspection**: List active topics and partition details.
- [ ] **Throughput Monitoring**: Measure message rates for critical topics.

## Phase 4: Analyser Development (Automation)
- [ ] Create a Python or Bash wrapper to automate SSH hops and command execution.
- [ ] Implement a polling loop (e.g., every 60 seconds).
- [ ] Export data to a summary report (JSON/CSV) or a lightweight Web Dashboard.

## Phase 5: Polishing & Alerts
- [ ] Add threshold-based alerts (e.g., alert if lag > 10,000).
- [ ] Log analyzer health and errors.
