# Frontend — Next.js Dashboard

The **Frontend** is a [Next.js](https://nextjs.org/) application that provides a
real-time operational dashboard for Distributed TaskFlow.

## Responsibilities

- Visualize job submission, progress, and completion in real time.
- Display queue depth, worker health, and consumer lag.
- Surface metrics and traces for operational insight.
- Provide management actions (retry, cancel, inspect) against the API.

## Key Technologies

- TypeScript / Next.js (React)
- API integration with the FastAPI service
- Charting & real-time updates (WebSocket/SSE or polling)

## Local Development

Ensure the API is running, then install dependencies and start the Next.js dev
server. The API base URL and other settings are configured via environment
variables.
