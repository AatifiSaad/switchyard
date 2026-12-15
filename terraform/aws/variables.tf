variable "name" {
  description = "Prefix for every resource"
  type        = string
  default     = "switchyard"
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "kubernetes_version" {
  description = "Pick a version in EKS standard support: aws eks describe-cluster-versions"
  type        = string
  default     = "1.33"
}

variable "node_instance_types" {
  type    = list(string)
  default = ["t3.large"]
}

variable "db_instance_class" {
  type    = string
  default = "db.t4g.micro"
}

variable "redis_node_type" {
  type    = string
  default = "cache.t4g.micro"
}

variable "kafka_instance_type" {
  type    = string
  default = "kafka.t3.small"
}

variable "production" {
  description = "true = Multi-AZ database, replicated Redis with failover, deletion protection"
  type        = bool
  default     = false
}
