# Least privilege, per literal topic name. WRITE on a topic also covers idempotent
# produce on current Kafka versions (KIP-679), so no cluster-level grant is needed.
locals {
  poller_acls = {
    for pair in setproduct(values(local.source_topics), ["WRITE", "DESCRIBE"]) :
    "${pair[0]}/${pair[1]}" => { topic = pair[0], operation = pair[1] }
  }
  sink_acls = merge(
    { for t in values(local.source_topics) : "${t}/READ" => { topic = t, operation = "READ" } },
    { for t in values(local.source_topics) : "${t}/DESCRIBE" => { topic = t, operation = "DESCRIBE" } },
    { "${local.dlq_topic}/WRITE" = { topic = local.dlq_topic, operation = "WRITE" } },
  )
}

resource "confluent_kafka_acl" "poller_topics" {
  for_each = local.poller_acls

  kafka_cluster {
    id = confluent_kafka_cluster.this.id
  }
  resource_type = "TOPIC"
  resource_name = each.value.topic
  pattern_type  = "LITERAL"
  principal     = "User:${confluent_service_account.poller.id}"
  host          = "*"
  operation     = each.value.operation
  permission    = "ALLOW"
  rest_endpoint = confluent_kafka_cluster.this.rest_endpoint

  credentials {
    key    = confluent_api_key.manager_kafka.id
    secret = confluent_api_key.manager_kafka.secret
  }
}

resource "confluent_kafka_acl" "sink_topics" {
  for_each = local.sink_acls

  kafka_cluster {
    id = confluent_kafka_cluster.this.id
  }
  resource_type = "TOPIC"
  resource_name = each.value.topic
  pattern_type  = "LITERAL"
  principal     = "User:${confluent_service_account.sink.id}"
  host          = "*"
  operation     = each.value.operation
  permission    = "ALLOW"
  rest_endpoint = confluent_kafka_cluster.this.rest_endpoint

  credentials {
    key    = confluent_api_key.manager_kafka.id
    secret = confluent_api_key.manager_kafka.secret
  }
}

resource "confluent_kafka_acl" "sink_group" {
  kafka_cluster {
    id = confluent_kafka_cluster.this.id
  }
  resource_type = "GROUP"
  resource_name = var.sink_group_id
  pattern_type  = "PREFIXED"
  principal     = "User:${confluent_service_account.sink.id}"
  host          = "*"
  operation     = "READ"
  permission    = "ALLOW"
  rest_endpoint = confluent_kafka_cluster.this.rest_endpoint

  credentials {
    key    = confluent_api_key.manager_kafka.id
    secret = confluent_api_key.manager_kafka.secret
  }
}
