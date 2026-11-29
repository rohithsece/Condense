# Condense configuration
Publish the root as one Node.js Transform. Expose HTTPS with internal port 8080; set PORT=8080 and KAFKA_BROKER, KAFKA_USERNAME, KAFKA_PASSWORD through deployment settings. Use one replica. If SaaS validation requires equal resources, set CPU request/limit to 100m and memory request/limit to 256MiB, subject to workspace quotas.

Kafka security: SASL_PLAINTEXT, SCRAM-SHA-512. Input topics: brainly-lifeline_ambulance-position and brainly-lifeline_road-incident. Output: brainly-lifeline_disruption-alert. The consumer group starts with brainly-lifeline_. Retained input replay occurs on restart; deduplicate output by event_id.

Check logs for ResQFlow v2 ready, /health for readiness, then use Start demo trip, closure, approve and advance in the dashboard. Verify output in Kafka. Expected initial synthetic closure example: baseline 8 min, current about 16 min, detour 10 min. Closure wait decreases over time. GPS is stale after 120 seconds; display consumers must honor expires_at.

This package does not change or certify the existing deployment. Prior UI showed Running but version label 1.0.0 alongside image tag 2.0.0; end-to-end verification remains required.
