variable "name_prefix" {
  description = "Resource name prefix (matches shared stack)."
  type        = string
}

variable "cluster_size" {
  description = "Number of brokers. Static list of broker_ips must match this length."
  type        = number
  default     = 3
}

variable "instance_type" {
  description = "EC2 instance type per broker. Default Graviton ARM with NVMe instance store."
  type        = string
  default     = "im4gn.2xlarge"

  # user-data.tftpl formats exactly one NVMe instance store; im4gn.8xlarge
  # has 2 and 16xlarge has 4, so those would fail at boot.
  validation {
    condition     = contains(["im4gn.large", "im4gn.xlarge", "im4gn.2xlarge", "im4gn.4xlarge"], var.instance_type)
    error_message = "instance_type must be an im4gn size with one NVMe instance store: im4gn.large, xlarge, 2xlarge or 4xlarge."
  }
}

variable "vpc_id" {
  description = "VPC the brokers live in."
  type        = string
}

variable "subnet_ids" {
  description = "Private subnet IDs for broker placement (length must be >= cluster_size)."
  type        = list(string)

  validation {
    condition     = length(var.subnet_ids) > 0
    error_message = "subnet_ids must contain at least one subnet for broker placement."
  }
}

variable "broker_ips" {
  description = "Static private IPs for brokers, one per broker. Must be within the matching subnet."
  type        = list(string)

  validation {
    condition     = length(var.broker_ips) >= var.cluster_size
    error_message = "broker_ips must have at least cluster_size entries (one static IP per broker)."
  }
}

variable "iam_instance_profile" {
  description = "IAM instance profile name attached to each broker (for SSM access)."
  type        = string
}

variable "allowed_client_sgs" {
  description = "Security groups permitted to reach Kafka (9092) and the admin/metrics endpoint (9644)."
  type        = list(string)
}

variable "redpanda_version" {
  description = "Redpanda package version the brokers install (dnf redpanda-<version>). Pinned so a new release cannot change results between runs unnoticed; bump it deliberately."
  type        = string
  default     = "26.3.2"
}
