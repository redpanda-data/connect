output "broker_endpoints" {
  description = "Comma-separated host:9092 list, suitable as Kafka bootstrap.servers."
  value       = join(",", [for ip in var.broker_ips : "${ip}:9092"])
}

output "metrics_endpoint" {
  description = "First broker's host:9644 — scraping point for Redpanda Prometheus metrics."
  value       = "${var.broker_ips[0]}:9644"
}

output "metrics_endpoints" {
  description = "Comma-separated host:9644 list — scrape all brokers because Redpanda's per-topic byte metrics are per-broker."
  value       = join(",", [for ip in var.broker_ips : "${ip}:9644"])
}

output "broker_sg_id" {
  description = "Broker security group ID — for downstream ingress rules from new client SGs."
  value       = aws_security_group.broker.id
}

output "broker_instance_ids" {
  description = "Comma-separated broker instance IDs, in node_id order: the runner reads their console output when the cluster never becomes healthy."
  value       = join(",", aws_instance.broker[*].id)
}
