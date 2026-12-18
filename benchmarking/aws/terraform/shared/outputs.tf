output "runner_instance_id" { value = aws_instance.runner.id }
output "load_gen_instance_id" { value = aws_instance.load_gen.id }
output "vpc_id" { value = aws_vpc.main.id }
output "private_subnet_ids" { value = aws_subnet.private[*].id }
output "public_subnet_ids" { value = aws_subnet.public[*].id }
output "results_bucket" { value = aws_s3_bucket.results.bucket }

# The Glue Iceberg REST catalog is addressed by account id (the iceberg sink's warehouse).
output "aws_account_id" { value = data.aws_caller_identity.current.account_id }

# Instance profile shared by the runner + load-gen hosts (SSM + S3 access). A
# connector stack that provisions its OWN EC2 source (e.g. self-hosted mongod)
# attaches this so the box is SSM-reachable and can self-stage the seeder from
# S3 during reset. RDS-backed stacks (postgres/mysql/oracle) ignore it.
output "bench_host_instance_profile" { value = aws_iam_instance_profile.bench_host.name }

# Role behind the instance profile, exported so a connector stack can attach
# narrowly-scoped extra policies (e.g. postgres's rds-db:connect for IAM DB
# auth) without shared/ needing to know about every stack's needs.
output "bench_host_role_name" { value = aws_iam_role.bench_host.name }

output "redpanda_broker_endpoints" { value = module.redpanda.broker_endpoints }
output "redpanda_metrics_endpoint" { value = module.redpanda.metrics_endpoint }
output "redpanda_metrics_endpoints" { value = module.redpanda.metrics_endpoints }
output "redpanda_broker_sg_id" { value = module.redpanda.broker_sg_id }
output "redpanda_broker_instance_ids" { value = module.redpanda.broker_instance_ids }
