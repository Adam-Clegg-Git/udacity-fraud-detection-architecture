# Real-Time Fraud Detection: Solution Architecture

A design for replacing a bank's batch fraud checks, which run hours late, with a system that scores each transaction as it happens. It's an architecture report, not code.

**Read it here: [report.md](report.md)**

It covers:

- splitting the system into microservices, and the events that pass between them
- replaying past transactions for compliance
- the console that fraud analysts work in
- monitoring, scaling, failures and recovering lost data
- security, rollout, and what the design gives up

## About

My project for Udacity's AI-Powered Software Engineer Nanodegree. The bank and its numbers are a course scenario.
