# Deploying Switchyard to AWS

Creates a VPC, an EKS cluster, RDS Postgres 16 (with pgvector), ElastiCache Redis, an MSK Kafka
cluster and an ECR repository, then deploys the app with `k8s/overlays/aws`.

**This costs money by the hour** (EKS control plane, NAT gateway, MSK brokers, RDS, nodes).
Run `terraform destroy` as soon as you have your demo or screenshots. Check current prices
with the AWS Pricing Calculator before you apply.

## Steps

```bash
cd terraform/aws
terraform init
terraform apply                                   # ~20-30 min (EKS and MSK are slow to create)
$(terraform output -raw configure_kubectl)        # point kubectl at the cluster

# Build and push the image
ECR=$(terraform output -raw ecr_repository_url)
aws ecr get-login-password | docker login --username AWS --password-stdin "${ECR%/*}"
docker build -t "$ECR:v1" ../.. && docker push "$ECR:v1"

# Secrets for the app
cd ../../k8s/overlays/aws
cp secrets.env.example secrets.env
#   SY_DATABASE_URL    <- terraform output -raw database_url
#   SY_REDIS_URL       <- terraform output -raw redis_url
#   SY_KAFKA_BOOTSTRAP <- terraform output -raw kafka_bootstrap
#   SY_INTERNAL_TOKEN  <- openssl rand -hex 32
#   ANTHROPIC_API_KEY / OPENAI_API_KEY
kustomize edit set image switchyard="$ECR:v1"
kubectl apply -k .                                # migrate job + all services
kubectl -n switchyard get pods -w
```

Install the AWS Load Balancer Controller to get a public URL from `ingress.yaml`, or test with
`kubectl -n switchyard port-forward svc/gateway 8000:8000`.

Then create a real tenant: `kubectl -n switchyard exec deploy/api -- switchyard create-tenant --id me --name Me`.

## Production gaps (good interview material)

- Secrets come from a git-ignored env file. Use External Secrets Operator with AWS Secrets Manager.
- MSK has no client authentication (security groups only). Use IAM auth or SASL/SCRAM.
- `production=false` means a single-AZ database, one Redis node and one NAT gateway.
- No WAF, no TLS on the ingress yet (add an ACM certificate).
- Scale workers on Kafka consumer lag with KEDA instead of CPU.

## Clean up

```bash
kubectl delete -k k8s/overlays/aws   # removes the load balancer first
terraform destroy
```
