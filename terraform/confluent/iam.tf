# Three identities: Terraform's manager (topics, ACLs, schemas), the poller (write
# source topics) and the sink (read source topics, write the DLQ). No app gets admin.

resource "confluent_service_account" "manager" {
  display_name = "${var.name_prefix}-manager"
  description  = "Terraform only: manages topics, ACLs and schemas"
}

resource "confluent_service_account" "poller" {
  display_name = "${var.name_prefix}-poller"
  description  = "GitHub poller: produces to github.* source topics"
}

resource "confluent_service_account" "sink" {
  display_name = "${var.name_prefix}-sink"
  description  = "Port sink: consumes source topics, produces to the DLQ"
}

resource "confluent_role_binding" "manager_cluster_admin" {
  principal   = "User:${confluent_service_account.manager.id}"
  role_name   = "CloudClusterAdmin"
  crn_pattern = confluent_kafka_cluster.this.rbac_crn
}

resource "confluent_role_binding" "manager_subjects" {
  principal   = "User:${confluent_service_account.manager.id}"
  role_name   = "ResourceOwner"
  crn_pattern = "${data.confluent_schema_registry_cluster.this.resource_name}/subject=github.*"
}

# Apps only read schemas; registration happens here, through Terraform.
resource "confluent_role_binding" "poller_subjects" {
  principal   = "User:${confluent_service_account.poller.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${data.confluent_schema_registry_cluster.this.resource_name}/subject=github.*"
}

resource "confluent_role_binding" "sink_subjects" {
  principal   = "User:${confluent_service_account.sink.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${data.confluent_schema_registry_cluster.this.resource_name}/subject=github.*"
}

resource "confluent_api_key" "manager_kafka" {
  display_name = "${var.name_prefix}-manager-kafka"
  description  = "Kafka API key for the manager service account"

  owner {
    id          = confluent_service_account.manager.id
    api_version = confluent_service_account.manager.api_version
    kind        = confluent_service_account.manager.kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.this.id
    api_version = confluent_kafka_cluster.this.api_version
    kind        = confluent_kafka_cluster.this.kind

    environment {
      id = confluent_environment.this.id
    }
  }

  depends_on = [confluent_role_binding.manager_cluster_admin]
}

resource "confluent_api_key" "manager_schema_registry" {
  display_name = "${var.name_prefix}-manager-schema-registry"
  description  = "Schema Registry API key for the manager service account"

  owner {
    id          = confluent_service_account.manager.id
    api_version = confluent_service_account.manager.api_version
    kind        = confluent_service_account.manager.kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.this.id
    api_version = data.confluent_schema_registry_cluster.this.api_version
    kind        = data.confluent_schema_registry_cluster.this.kind

    environment {
      id = confluent_environment.this.id
    }
  }

  depends_on = [confluent_role_binding.manager_subjects]
}

resource "confluent_api_key" "poller_kafka" {
  display_name = "${var.name_prefix}-poller-kafka"
  description  = "Kafka API key for the poller service account"

  owner {
    id          = confluent_service_account.poller.id
    api_version = confluent_service_account.poller.api_version
    kind        = confluent_service_account.poller.kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.this.id
    api_version = confluent_kafka_cluster.this.api_version
    kind        = confluent_kafka_cluster.this.kind

    environment {
      id = confluent_environment.this.id
    }
  }
}

resource "confluent_api_key" "poller_schema_registry" {
  display_name = "${var.name_prefix}-poller-schema-registry"
  description  = "Schema Registry API key for the poller service account"

  owner {
    id          = confluent_service_account.poller.id
    api_version = confluent_service_account.poller.api_version
    kind        = confluent_service_account.poller.kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.this.id
    api_version = data.confluent_schema_registry_cluster.this.api_version
    kind        = data.confluent_schema_registry_cluster.this.kind

    environment {
      id = confluent_environment.this.id
    }
  }

  depends_on = [confluent_role_binding.poller_subjects]
}

resource "confluent_api_key" "sink_kafka" {
  display_name = "${var.name_prefix}-sink-kafka"
  description  = "Kafka API key for the sink service account"

  owner {
    id          = confluent_service_account.sink.id
    api_version = confluent_service_account.sink.api_version
    kind        = confluent_service_account.sink.kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.this.id
    api_version = confluent_kafka_cluster.this.api_version
    kind        = confluent_kafka_cluster.this.kind

    environment {
      id = confluent_environment.this.id
    }
  }
}

resource "confluent_api_key" "sink_schema_registry" {
  display_name = "${var.name_prefix}-sink-schema-registry"
  description  = "Schema Registry API key for the sink service account"

  owner {
    id          = confluent_service_account.sink.id
    api_version = confluent_service_account.sink.api_version
    kind        = confluent_service_account.sink.kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.this.id
    api_version = data.confluent_schema_registry_cluster.this.api_version
    kind        = data.confluent_schema_registry_cluster.this.kind

    environment {
      id = confluent_environment.this.id
    }
  }

  depends_on = [confluent_role_binding.sink_subjects]
}
