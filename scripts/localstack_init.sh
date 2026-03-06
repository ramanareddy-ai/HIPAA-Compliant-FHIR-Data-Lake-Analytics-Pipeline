#!/bin/bash
# LocalStack initialization script
# Creates AWS resources for local development (mirrors production Terraform)
set -e

echo "==> Initializing LocalStack AWS resources for HIPAA dev environment..."

AWS_CMD="aws --endpoint-url=http://localhost:4566 --region us-east-1"
ACCOUNT="000000000000"
ENV="dev"

# ─── KMS Keys ────────────────────────────────────────────────────────────────
echo "--> Creating KMS key for PHI encryption..."
KMS_KEY_ID=$($AWS_CMD kms create-key \
    --description "HIPAA PHI encryption key - local dev" \
    --tags TagKey=Environment,TagValue=dev TagKey=Compliance,TagValue=HIPAA \
    --query 'KeyMetadata.KeyId' --output text)

$AWS_CMD kms create-alias \
    --alias-name alias/hipaa-phi-dev \
    --target-key-id "$KMS_KEY_ID"

echo "    KMS Key ID: $KMS_KEY_ID"
echo "    KMS ARN: arn:aws:kms:us-east-1:$ACCOUNT:key/$KMS_KEY_ID"

# ─── S3 Buckets ──────────────────────────────────────────────────────────────
echo "--> Creating S3 buckets (Bronze/Silver/Gold/Audit)..."
for LAYER in bronze silver gold audit; do
    BUCKET="hipaa-lakehouse-${LAYER}-${ENV}"
    $AWS_CMD s3api create-bucket --bucket "$BUCKET"
    $AWS_CMD s3api put-bucket-versioning \
        --bucket "$BUCKET" \
        --versioning-configuration Status=Enabled
    $AWS_CMD s3api put-bucket-encryption \
        --bucket "$BUCKET" \
        --server-side-encryption-configuration "{
            \"Rules\": [{
                \"ApplyServerSideEncryptionByDefault\": {
                    \"SSEAlgorithm\": \"aws:kms\",
                    \"KMSMasterKeyID\": \"$KMS_KEY_ID\"
                },
                \"BucketKeyEnabled\": true
            }]
        }"
    echo "    Created: s3://$BUCKET"
done

# ─── CloudWatch Log Groups ────────────────────────────────────────────────────
echo "--> Creating CloudWatch log groups..."
$AWS_CMD logs create-log-group \
    --log-group-name "/hipaa/phi-access/dev"
$AWS_CMD logs create-log-group \
    --log-group-name "/aws/vpc/hipaa-lakehouse-dev"
$AWS_CMD logs create-log-group \
    --log-group-name "/aws/msk/hipaa-dev"

# ─── Secrets Manager ─────────────────────────────────────────────────────────
echo "--> Creating Secrets Manager entries..."
$AWS_CMD secretsmanager create-secret \
    --name "hipaa/redshift/admin-dev" \
    --secret-string '{"username":"hipaa_admin","password":"dev_password_change_me","port":5432,"dbname":"hipaa_dev","host":"postgres-dw"}'

$AWS_CMD secretsmanager create-secret \
    --name "airflow/connections/kafka_default" \
    --secret-string '{"bootstrap_servers":"kafka:9092"}'

echo ""
echo "==> LocalStack initialization complete!"
echo ""
echo "Environment variables for local development:"
echo "  KMS_PHI_KEY_ARN=arn:aws:kms:us-east-1:$ACCOUNT:key/$KMS_KEY_ID"
echo "  S3_BRONZE_BUCKET=hipaa-lakehouse-bronze-dev"
echo "  S3_SILVER_BUCKET=hipaa-lakehouse-silver-dev"
echo "  S3_GOLD_BUCKET=hipaa-lakehouse-gold-dev"
echo "  S3_AUDIT_BUCKET=hipaa-lakehouse-audit-dev"
echo "  AWS_ENDPOINT_URL=http://localhost:4566"
