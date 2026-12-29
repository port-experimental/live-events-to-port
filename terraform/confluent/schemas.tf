# Schemas are registered here, not by the apps (AVRO_AUTO_REGISTER=false), so a
# contract change goes through review. BACKWARD lets consumers read old and new data.
resource "confluent_subject_config" "value" {
  for_each = local.source_topics

  subject_name        = "${each.value}-value"
  compatibility_level = "BACKWARD"
  rest_endpoint       = data.confluent_schema_registry_cluster.this.rest_endpoint

  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.this.id
  }

  credentials {
    key    = confluent_api_key.manager_schema_registry.id
    secret = confluent_api_key.manager_schema_registry.secret
  }
}

resource "confluent_schema" "value" {
  for_each = local.source_topics

  subject_name  = "${each.value}-value"
  format        = "AVRO"
  schema        = file("${local.schema_dir}/${each.key}.avsc")
  rest_endpoint = data.confluent_schema_registry_cluster.this.rest_endpoint

  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.this.id
  }

  credentials {
    key    = confluent_api_key.manager_schema_registry.id
    secret = confluent_api_key.manager_schema_registry.secret
  }

  depends_on = [confluent_subject_config.value]
}
