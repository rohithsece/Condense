# ResQFlow AI - Complete Hackathon Source

The root contains the latest integrated V2 implementation: V1 route assessment and Kafka processing plus the dispatcher frontend, approval controls, synthetic scenarios and simulated roadside warnings. archive/v1 preserves the earlier source ZIP for reference; run the root for the integrated application.

## Quick start
Use Node.js 22. Run npm install, npm test, then set the environment variables listed in .env.example and run npm start. Open http://localhost:8080. Node does not load .env automatically. For Docker Compose, copy .env.example to .env, set your private credentials and run docker compose up --build.

## Contents
worker.js: Kafka ingestion, output, HTTP backend and demo scenarios.
engine.js: directed graph ETA, closure waits, congestion, detours and display selection.
dashboard.html: dispatcher dashboard, schematic route graph, controls and audit timeline.
engine.test.js: ten route tests.
package.json: exact KafkaJS dependency 2.2.4.
Dockerfile, compose.yaml, .env.example, DEPLOYMENT.md: deployment configuration and instructions.
archive/v1: original six-file source snapshot.

## Recent integrated changes
Dispatcher approvals validate the current proposal and GPS freshness. Approved routes update the simulated next-junction display. Expired incidents are ignored; arrived trips clear displays. Older input updates are ignored, state is bounded, and dashboard display expiry is enforced. The root package version is aligned to 2.0.0 for this distribution.

## Scope
Synthetic GPS and traffic only, schematic road graph, stepwise demo movement, rule-based explanations, no physical LED or real vehicle control. HTTP dispatcher endpoints are a demo without user authentication; restrict access. State is in memory. Source packaging and offline tests do not prove live deployment success. Do not run both archived V1 and integrated V2 against the same output for the final demo.

Credentials, local reports, screenshots, Git metadata and installed dependencies are excluded. Install dependencies with npm install. See VERIFICATION.txt and SHA256SUMS.txt.
