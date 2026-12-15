output "configure_kubectl" {
  value = "aws eks update-kubeconfig --region ${var.region} --name ${module.eks.cluster_name}"
}

output "ecr_repository_url" {
  value = aws_ecr_repository.this.repository_url
}

output "database_url" {
  value     = "postgresql://switchyard:${random_password.db.result}@${aws_db_instance.this.address}:5432/switchyard"
  sensitive = true
}

output "redis_url" {
  value = "rediss://${aws_elasticache_replication_group.this.primary_endpoint_address}:6379/0"
}

output "kafka_bootstrap" {
  value = aws_msk_cluster.this.bootstrap_brokers_tls
}
