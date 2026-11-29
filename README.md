# ResQFlow AI: Real-Time Ambulance Route Recovery

**Configure 2026 | The Mobility Hackathon (Condense x Bosch MPS) | Team: Brainly Lifeline**

ResQFlow AI is a decision-support prototype for emergency dispatchers. It watches simulated ambulance and road-incident event streams, detects when an incident disrupts an active ambulance trip, estimates the added delay, compares detours, and lets a human dispatcher approve or reject the recommendation. The streaming pipeline runs on **Condense**.

> **Everything in this project uses synthetic data.** No real ambulances, patients, traffic feeds or road infrastructure are connected or controlled.


## The problem and the user

**User:** emergency dispatcher / control-room operator.

**Problem:** a road closure or heavy congestion on an ambulance's planned route can add minutes to a trip. The dispatcher receives fragmented updates and has little time to compare alternatives.

**What ResQFlow does:** detect the disruption from live events, quantify the delay, rank feasible detours, and present a clear option for human approval.

In our synthetic test scenario, a 10-minute closure raised an 8-minute trip to 16 minutes, and the recommended detour brought it to 10 minutes. This is a simulation result only, not evidence of real-world improvement.

## Architecture

```
 Simulator (synthetic)         Condense-managed Kafka              Condense application
 ambulance-position  ───►  brainly-lifeline_ambulance-position ─┐
 road-incident       ───►  brainly-lifeline_road-incident     ──┤   1. Ingest
                                                                ├─► 2. Process (validate, filter stale,
                                                                │      match incident to route corridor)
                                                                │   3. Transform (ETA, delay, route scoring
                                                                │      into route_assessment)
                                                                └─► 4. Route (publish result)
                                                                         │
                                                  brainly-lifeline_disruption-alert ◄─┘
                                                                         │
                                                                         ▼
                                              Dashboard: live map, incident, baseline vs affected ETA,
                                              ranked routes, dispatcher approve/reject, audit timeline,
                                              simulated roadside LED warnings
```

## How Condense is used

The ResQFlow application is deployed in our team's Condense workspace and runs the four pipeline stages:

1. **Ingestion:** consumes `ambulance-position` and `road-incident` events from the Condense-managed Kafka cluster.
2. **Processing:** validates events, discards invalid or stale data, and matches incidents to each ambulance's planned route corridor.
3. **Transformation:** calculates baseline ETA and delay, scores alternative routes, and builds a normalized `route_assessment` record (impact level, delay, ranked options, reason codes).
4. **Routing:** publishes the result to `disruption-alert` for the dashboard to consume.

All topics and consumer groups use our team prefix `brainly-lifeline_`.

## Kafka topics

| Topic | Purpose |
|---|---|
| `brainly-lifeline_ambulance-position` | Simulated ambulance GPS, speed and status |
| `brainly-lifeline_road-incident` | Simulated road closures and congestion |
| `brainly-lifeline_disruption-alert` | Condense output: route assessment and ranked options |

`<ADD ANY OTHER TOPICS USED BY THE CODE>`

## Repository structure

```
ResQFlow_AI/
  <FILL IN: list the real files and folders, for example>
  <backend/application file(s)>   Condense application (Node.js)
  <simulator>                     Synthetic event generator
  <dashboard files>               Dispatcher dashboard (HTML/JavaScript)
  Dockerfile                      Container build for Condense
```

## Setup and run

### Prerequisites

- Node.js `<VERSION>`
- A Condense workspace with Kafka access and topics under your team prefix
- Docker (only if you build the image yourself)

### Configuration

Set these environment variables. **Never commit real values.** Use the variable names the code actually reads (check the source and edit this table if they differ).

| Variable | Description |
|---|---|
| 20.219.168.118:9093 | Kafka bootstrap address from the Condense Kafka portal |
| brainly-lifeline | Kafka username (team identity) |
| -eiwJFh6TaDXsEnZ9zyNFbsCpaGvd1Pz | Kafka password (secret, set in Condense settings or a local `.env`) |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_PLAINTEXT` |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` |
| `TOPIC_PREFIX` | `brainly-lifeline_` |
| `PORT` | HTTP port for the dashboard (8080) |

### Run locally

```bash
cd ResQFlow_AI
npm install
# create a .env file with the variables above (it is git-ignored)
npm start
```

### Deploy on Condense

1. In your Condense workspace, create a JavaScript application.
2. Add the code from `ResQFlow_AI/`.
3. Set the environment variables above.
4. Set CPU and memory requests equal to limits (we used 100m CPU and 256 MiB memory).
5. Publish the application and open the dashboard on its port.



## Safety and responsible design

- Route calculations use deterministic code on a cached road graph.
- A human must approve a route before it is treated as selected.
- Stale GPS or incident data is flagged and blocks approval.
- Every recommendation and dispatcher decision is logged.
- Explanations are generated from computed values using templates, not from a language model.
- Roadside LED alerts are simulated on screen only.

## Limitations

- All data is synthetic, and the demo centers on one main scenario.
- No live traffic feed; the road network is small and cached.
- Route times are model estimates, not predictions from live traffic.
- Replayed events can reuse event IDs.
- No claim of real-world response-time improvement is made.

## Next steps

- Build a live road-speed graph from simulated probe vehicles with windowed aggregation on Condense.
- Support several ambulances and shared-route conflicts.
- Add a hospital-capacity stream.
- Validate with real traffic data and review safety with emergency-services partners before any real use.

## Declarations

- **AI tools used:** ChatGPT was used to help generate the project code and report. Claude was used for planning, the submission write-up and this README. 

- **Built during the hackathon window:** the backend and pipeline were built between 28 and 29 November 2026. `

## Team


## License

MIT License. See [LICENSE](LICENSE).
