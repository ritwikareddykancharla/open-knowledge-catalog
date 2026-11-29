#!/usr/bin/env bash
set -euo pipefail

unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_DEFAULT_PROFILE
export AWS_PROFILE="portfolio"
export AWS_DEFAULT_REGION="us-west-2"

ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
REGION="$AWS_DEFAULT_REGION"
PROJECT="okc-catalog"
BUCKET="${PROJECT}-web-${ACCOUNT_ID}-${REGION}"
LAMBDA_NAME="${PROJECT}-api-origin"
ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/DeskPilotBedrockApiRole"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "==> Deploying Open Knowledge Catalog to Account ${ACCOUNT_ID} (${REGION})"

# 1. Private S3 bucket
if ! aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  aws s3api create-bucket --bucket "$BUCKET" --region "$REGION" \
    --create-bucket-configuration LocationConstraint="$REGION" >/dev/null
fi
aws s3api put-public-access-block --bucket "$BUCKET" \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

aws s3 cp "${REPO_ROOT}/web/index.html" "s3://${BUCKET}/index.html" --content-type "text/html; charset=utf-8" --cache-control "no-cache"
aws s3 cp "${REPO_ROOT}/web/architecture.svg" "s3://${BUCKET}/architecture.svg" --content-type "image/svg+xml" --cache-control "public, max-age=300"
aws s3 cp "${REPO_ROOT}/web/architecture.excalidraw" "s3://${BUCKET}/architecture.excalidraw" --content-type "application/json" --cache-control "public, max-age=300"

# 2. Package & deploy AWS Lambda Function URL
BUILD_ZIP="/tmp/${LAMBDA_NAME}.zip"
rm -f "$BUILD_ZIP"
(cd "$REPO_ROOT" && zip -q -r "$BUILD_ZIP" okc -x "*/__pycache__/*" "*.pyc")

if aws lambda get-function --function-name "$LAMBDA_NAME" >/dev/null 2>&1; then
  aws lambda update-function-code --function-name "$LAMBDA_NAME" --zip-file "fileb://${BUILD_ZIP}" >/dev/null
  aws lambda wait function-updated --function-name "$LAMBDA_NAME"
  aws lambda update-function-configuration --function-name "$LAMBDA_NAME" \
    --runtime python3.12 --handler okc.server.lambda_handler \
    --timeout 25 --memory-size 512 \
    --environment "Variables={OKC_BEDROCK_MODEL=us.amazon.nova-lite-v1:0}" >/dev/null
else
  aws lambda create-function --function-name "$LAMBDA_NAME" \
    --runtime python3.12 --role "$ROLE_ARN" \
    --handler okc.server.lambda_handler \
    --zip-file "fileb://${BUILD_ZIP}" \
    --timeout 25 --memory-size 512 \
    --environment "Variables={OKC_BEDROCK_MODEL=us.amazon.nova-lite-v1:0}" >/dev/null
fi
aws lambda wait function-active --function-name "$LAMBDA_NAME"

FUNC_URL="$(aws lambda get-function-url-config --function-name "$LAMBDA_NAME" --query FunctionUrl --output text 2>/dev/null || true)"
if [[ -z "$FUNC_URL" || "$FUNC_URL" == "None" ]]; then
  FUNC_URL="$(aws lambda create-function-url-config --function-name "$LAMBDA_NAME" --auth-type NONE --query FunctionUrl --output text)"
fi
aws lambda add-permission --function-name "$LAMBDA_NAME" \
  --statement-id FunctionURLAllowPublicAccess \
  --action lambda:InvokeFunctionUrl \
  --principal "*" \
  --function-url-auth-type NONE >/dev/null 2>&1 || true
aws lambda add-permission --function-name "$LAMBDA_NAME" \
  --statement-id FunctionURLInvokeFunctionPublic \
  --action lambda:InvokeFunction \
  --principal "*" \
  --invoked-via-function-url >/dev/null 2>&1 || true

LAMBDA_HOST="$(echo "$FUNC_URL" | sed -E 's|^https?://([^/]+)/?.*|\1|')"
echo "    Lambda URL: ${FUNC_URL}"

# 3. CloudFront OAC
OAC_NAME="${PROJECT}-oac"
OAC_ID="$(aws cloudfront list-origin-access-controls --query "OriginAccessControlList.Items[?Name=='${OAC_NAME}'].Id | [0]" --output text 2>/dev/null || true)"
if [[ -z "$OAC_ID" || "$OAC_ID" == "None" ]]; then
  OAC_ID="$(aws cloudfront create-origin-access-control \
    --origin-access-control-config "Name=${OAC_NAME},Description=OAC for ${PROJECT},SigningProtocol=sigv4,SigningBehavior=always,OriginAccessControlOriginType=s3" \
    --query OriginAccessControl.Id --output text)"
fi

# 4. CloudFront Distribution
COMMENT="Open Knowledge Catalog (${PROJECT})"
DIST_ID="$(aws cloudfront list-distributions --query "DistributionList.Items[?Comment=='${COMMENT}'].Id | [0]" --output text 2>/dev/null || true)"
if [[ -z "$DIST_ID" || "$DIST_ID" == "None" ]]; then
  CF_JSON="/tmp/${PROJECT}-cf.json"
  cat > "$CF_JSON" <<EOF
{
  "CallerReference": "${PROJECT}-$(date +%s)",
  "Comment": "${COMMENT}",
  "Enabled": true,
  "DefaultRootObject": "index.html",
  "PriceClass": "PriceClass_100",
  "Origins": {
    "Quantity": 2,
    "Items": [
      {
        "Id": "s3-web",
        "DomainName": "${BUCKET}.s3.${REGION}.amazonaws.com",
        "S3OriginConfig": { "OriginAccessIdentity": "" },
        "OriginAccessControlId": "${OAC_ID}"
      },
      {
        "Id": "lambda-api",
        "DomainName": "${LAMBDA_HOST}",
        "CustomOriginConfig": {
          "HTTPPort": 80,
          "HTTPSPort": 443,
          "OriginProtocolPolicy": "https-only",
          "OriginSslProtocols": { "Quantity": 1, "Items": ["TLSv1.2"] }
        }
      }
    ]
  },
  "DefaultCacheBehavior": {
    "TargetOriginId": "s3-web",
    "ViewerProtocolPolicy": "redirect-to-https",
    "AllowedMethods": { "Quantity": 2, "Items": ["GET", "HEAD"], "CachedMethods": { "Quantity": 2, "Items": ["GET", "HEAD"] } },
    "Compress": true,
    "CachePolicyId": "658327ea-f89d-4fab-a63d-7e88639e58f6"
  },
  "CacheBehaviors": {
    "Quantity": 1,
    "Items": [
      {
        "PathPattern": "/api/*",
        "TargetOriginId": "lambda-api",
        "ViewerProtocolPolicy": "redirect-to-https",
        "AllowedMethods": { "Quantity": 7, "Items": ["GET", "HEAD", "OPTIONS", "PUT", "POST", "PATCH", "DELETE"], "CachedMethods": { "Quantity": 2, "Items": ["GET", "HEAD"] } },
        "Compress": true,
        "CachePolicyId": "4135ea2d-6df8-44a3-9df3-4b5a84be39ad",
        "OriginRequestPolicyId": "b689b0a8-53d0-40ab-baf2-68738e2966ac"
      }
    ]
  }
}
EOF
  DIST_ID="$(aws cloudfront create-distribution --distribution-config "file://${CF_JSON}" --query Distribution.Id --output text)"
fi

DIST_DOMAIN="$(aws cloudfront get-distribution --id "$DIST_ID" --query Distribution.DomainName --output text)"

POLICY_JSON="/tmp/${PROJECT}-s3-policy.json"
cat > "$POLICY_JSON" <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowCloudFrontServicePrincipalReadOnly",
      "Effect": "Allow",
      "Principal": { "Service": "cloudfront.amazonaws.com" },
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::${BUCKET}/*",
      "Condition": {
        "StringEquals": {
          "AWS:SourceArn": "arn:aws:cloudfront::${ACCOUNT_ID}:distribution/${DIST_ID}"
        }
      }
    }
  ]
}
EOF
aws s3api put-bucket-policy --bucket "$BUCKET" --policy "file://${POLICY_JSON}"
aws cloudfront create-invalidation --distribution-id "$DIST_ID" --paths "/*" >/dev/null

echo "==> Open Knowledge Catalog Deployed!"
echo "    Distribution ID: ${DIST_ID}"
echo "    Live HTTPS URL:  https://${DIST_DOMAIN}"
