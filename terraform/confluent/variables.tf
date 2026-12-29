variable "confluent_cloud_api_key" {
  description = "Confluent Cloud API key (cloud resource management), e.g. from TF_VAR_confluent_cloud_api_key."
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Confluent Cloud API secret."
  type        = string
  sensitive   = true
}

variable "name_prefix" {
  description = "Prefix for environment, cluster and service account names."
  type        = string
  default     = "live-events-to-port"
}

variable "stream_governance_package" {
  description = "Stream Governance package for the environment: ESSENTIALS or ADVANCED."
  type        = string
  default     = "ESSENTIALS"

  validation {
    condition     = contains(["ESSENTIALS", "ADVANCED"], var.stream_governance_package)
    error_message = "stream_governance_package must be ESSENTIALS or ADVANCED."
  }
}

variable "cluster_type" {
  description = "Kafka cluster type: basic or standard."
  type        = string
  default     = "basic"

  validation {
    condition     = contains(["basic", "standard"], var.cluster_type)
    error_message = "cluster_type must be basic or standard."
  }
}

variable "cloud" {
  description = "Cloud provider: AWS, GCP or AZURE."
  type        = string
  default     = "AWS"
}

variable "region" {
  description = "Cloud region for the cluster."
  type        = string
  default     = "eu-west-1"
}

variable "partitions" {
  description = "Partitions per source topic. Ordering holds per key (Port entity) within a partition."
  type        = number
  default     = 3
}

variable "source_cleanup_policy" {
  description = "compact keeps the latest record per entity forever (full replay); delete uses retention_ms."
  type        = string
  default     = "compact"

  validation {
    condition     = contains(["compact", "delete"], var.source_cleanup_policy)
    error_message = "source_cleanup_policy must be compact or delete."
  }
}

variable "retention_ms" {
  description = "Retention for source topics when source_cleanup_policy = delete."
  type        = number
  default     = 604800000 # 7 days
}

variable "dlq_retention_ms" {
  description = "Retention for the dead-letter topic."
  type        = number
  default     = 1209600000 # 14 days
}

variable "sink_group_id" {
  description = "Consumer group id used by the sink (ACL grants READ on this prefix)."
  type        = string
  default     = "live-events-to-port-sink"
}
