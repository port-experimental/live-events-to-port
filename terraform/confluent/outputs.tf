output "kafka_bootstrap_servers" {
  description = "KAFKA_BOOTSTRAP_SERVERS for both apps."
  value       = trimprefix(confluent_kafka_cluster.this.bootstrap_endpoint, "SASL_SSL://")
}

output "schema_registry_url" {
  description = "SCHEMA_REGISTRY_URL for both apps."
  value       = data.confluent_schema_registry_cluster.this.rest_endpoint
}

output "poller_kafka_api_key" {
  value     = confluent_api_key.poller_kafka.id
  sensitive = true
}

output "poller_kafka_api_secret" {
  value     = confluent_api_key.poller_kafka.secret
  sensitive = true
}

output "poller_schema_registry_api_key" {
  value     = confluent_api_key.poller_schema_registry.id
  sensitive = true
}

output "poller_schema_registry_api_secret" {
  value     = confluent_api_key.poller_schema_registry.secret
  sensitive = true
}

output "sink_kafka_api_key" {
  value     = confluent_api_key.sink_kafka.id
  sensitive = true
}

output "sink_kafka_api_secret" {
  value     = confluent_api_key.sink_kafka.secret
  sensitive = true
}

output "sink_schema_registry_api_key" {
  value     = confluent_api_key.sink_schema_registry.id
  sensitive = true
}

output "sink_schema_registry_api_secret" {
  value     = confluent_api_key.sink_schema_registry.secret
  sensitive = true
}
