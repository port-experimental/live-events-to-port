locals {
  # Keys match the .avsc file names under src/live_events_to_port/schemas.
  source_topics = {
    repository   = "github.repository.v1"
    pull_request = "github.pull_request.v1"
    workflow_run = "github.workflow_run.v1"
  }
  dlq_topic  = "github.dlq.v1"
  schema_dir = "${path.module}/../../src/live_events_to_port/schemas"
}

resource "confluent_environment" "this" {
  display_name = var.name_prefix

  stream_governance {
    package = var.stream_governance_package
  }
}

resource "confluent_kafka_cluster" "this" {
  display_name = var.name_prefix
  availability = "SINGLE_ZONE"
  cloud        = var.cloud
  region       = var.region

  dynamic "basic" {
    for_each = var.cluster_type == "basic" ? [1] : []
    content {}
  }

  dynamic "standard" {
    for_each = var.cluster_type == "standard" ? [1] : []
    content {}
  }

  environment {
    id = confluent_environment.this.id
  }
}

data "confluent_schema_registry_cluster" "this" {
  environment {
    id = confluent_environment.this.id
  }

  depends_on = [confluent_kafka_cluster.this]
}
