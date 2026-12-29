resource "confluent_kafka_topic" "source" {
  for_each = local.source_topics

  kafka_cluster {
    id = confluent_kafka_cluster.this.id
  }
  topic_name       = each.value
  partitions_count = var.partitions
  rest_endpoint    = confluent_kafka_cluster.this.rest_endpoint
  config = var.source_cleanup_policy == "compact" ? {
    "cleanup.policy" = "compact"
    } : {
    "cleanup.policy" = "delete"
    "retention.ms"   = tostring(var.retention_ms)
  }

  credentials {
    key    = confluent_api_key.manager_kafka.id
    secret = confluent_api_key.manager_kafka.secret
  }
}

resource "confluent_kafka_topic" "dlq" {
  kafka_cluster {
    id = confluent_kafka_cluster.this.id
  }
  topic_name       = local.dlq_topic
  partitions_count = 1
  rest_endpoint    = confluent_kafka_cluster.this.rest_endpoint
  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = tostring(var.dlq_retention_ms)
  }

  credentials {
    key    = confluent_api_key.manager_kafka.id
    secret = confluent_api_key.manager_kafka.secret
  }
}
